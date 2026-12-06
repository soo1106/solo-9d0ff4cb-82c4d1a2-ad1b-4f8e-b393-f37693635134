"""停机演练引擎。

状态机
------
Drill.phase:

    ready ──power-outage──▶ outage ──全部设备在 UPS 时限内确认──▶ succeeded
                               │
                               └──UPS 供电耗尽（截止裁决）──────▶ failed

裁决时钟（本次修复的核心）
--------------------------
供电时限从**触发断电的同一刻**起算：``deadline_mono = outage_mono +
ups_remaining_seconds``（单调时钟，不受墙钟/服务卡顿影响）。它是唯一裁决线：

* 到点后任何代码路径（UPS 看门狗、状态查询 ``drill_dict``、回执入库、
  停机指令下发守卫）都会先调用 ``ensure_cutoff_verdict`` 落定失败；
  因此即使看门狗协程因事件循环卡顿/调度延迟“还没运行”，``GET`` 状态查询
  也会立即返回 ``failed`` 与**截止时**未确认的设备清单。
* 回执入库前先比较 ``time.monotonic()`` 与截止时刻：到期及以后送达的回执
  一律进入 ``late_receipts``，绝不把设备改成 confirmed、绝不触发成功。
* 主机关机指令在“日志全部落盘之后、真正下发之前”再过一次截止守卫；
  存储指令在双主机闸门满足后、下发之前同样过守卫。电耗尽即停发所有
  主机与存储停机指令（慢落盘越过时限也不会补发）。
* 终判时冻结各设备在截止瞬间的阶段到 ``cutoff_snapshot``，序列化对外
  报告的设备状态以该快照为准；此后协程继续落盘（真实日志仍写共享卷、
  仍可回读）或迟到回执到达，都不再回改设备阶段与终判。

规则落地
--------
1. 断电瞬间 ``phase=outage``，此后日志提交一律被 API 层拒绝（409）。
2. 每台主机的收尾协程：先按受理顺序、以 ``flush_delay_seconds`` 为每条延迟
   把已受理日志逐条写入共享卷（真实 JSONL + fsync）；全部落盘后才尝试
   下发关机指令，且下发前检查截止时刻；可达主机再等 ``ack_delay_seconds``
   收到回执并置 confirmed（回执晚于截止则登记迟到）。
3. 两台主机都 confirmed 后，编排器才下发共享存储停机指令；存储经
   ``storage_ack_delay_seconds`` 后确认；全部确认且仍在时限内则 succeeded。
4. UPS 时限到点终判 failed，``unconfirmed_devices`` 列出所有未确认关机的设备
   （慢落盘主机 + 尚未收到指令/回执的存储等），清单状态取自截止快照。
5. 终判/截止后到达的任何回执只记入 ``late_receipts`` 与事件流，绝不回改状态
   或结论；编排器与各主机协程也不会再下发任何停机指令。
"""

from __future__ import annotations

import asyncio
import itertools
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from .schemas import DrillConfigIn, HostConfigIn, LogIn
from .volume import VolumeStore

HOST_IDS = ("h1", "h2")
HOST_NAMES: dict[str, str] = {"h1": "日志主机 h1", "h2": "日志主机 h2"}
STORAGE_ID = "storage"
STORAGE_NAME = "共享存储"

PHASE_READY = "ready"
PHASE_OUTAGE = "outage"
PHASE_SUCCEEDED = "succeeded"
PHASE_FAILED = "failed"

# 设备/主机阶段
HOST_ACCEPTING = "accepting"
HOST_DRAINING = "draining"
HOST_SHUTTING_DOWN = "shutting_down"
HOST_CONFIRMED = "confirmed"

STORAGE_IDLE = "idle"          # 尚未收到停机指令（主机未全部确认）
STORAGE_COMMANDED = "commanded"  # 已下发指令，等待回执
STORAGE_CONFIRMED = "confirmed"


class ApiError(Exception):
    """带 HTTP 状态码与机器可读 code 的业务错误。"""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


def _deadline_wall(seconds: float) -> str:
    return (datetime.now().astimezone() + timedelta(seconds=seconds)).isoformat(
        timespec="milliseconds"
    )


@dataclass
class Event:
    seq: int
    wall: str
    type: str
    message: str
    elapsed: float | None = None
    data: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "wall": self.wall,
            "elapsed_seconds_since_outage": self.elapsed,
            "type": self.type,
            "message": self.message,
            "data": self.data,
        }


@dataclass
class LogRecord:
    seq: int
    host_id: str
    level: str
    message: str
    accepted_wall: str
    flush_delay_seconds: float
    persisted: bool = False
    persisted_wall: str | None = None
    elapsed_persisted: float | None = None
    volume_path: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "host_id": self.host_id,
            "level": self.level,
            "message": self.message,
            "accepted_wall": self.accepted_wall,
            "flush_delay_seconds": self.flush_delay_seconds,
            "persisted": self.persisted,
            "persisted_wall": self.persisted_wall,
            "elapsed_seconds_since_outage": self.elapsed_persisted,
            "volume_path": self.volume_path,
        }

    def volume_record(self, drill_id: str) -> dict[str, Any]:
        """写入共享卷 JSONL 的记录结构（与 API 回读结构一致）。"""
        return {
            "schema": "shutdown-drill/log-record/v1",
            "drill_id": drill_id,
            "host_id": self.host_id,
            "seq": self.seq,
            "level": self.level,
            "message": self.message,
            "accepted_at": self.accepted_wall,
            "persisted_at": self.persisted_wall,
            "flush_delay_seconds": self.flush_delay_seconds,
        }


@dataclass
class HostState:
    id: str
    name: str
    unreachable: bool
    flush_delay_seconds: float
    ack_delay_seconds: float
    phase: str = HOST_ACCEPTING
    shutdown_command_wall: str | None = None
    shutdown_command_elapsed: float | None = None
    confirmed_wall: str | None = None
    confirmed_elapsed: float | None = None
    logs: list[LogRecord] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "kind": "log_host",
            "unreachable": self.unreachable,
            "phase": self.phase,
            "flush_delay_seconds": self.flush_delay_seconds,
            "ack_delay_seconds": self.ack_delay_seconds,
            "accepted_log_count": len(self.logs),
            "persisted_log_count": sum(1 for r in self.logs if r.persisted),
            "shutdown_command_wall": self.shutdown_command_wall,
            "shutdown_command_elapsed_seconds": self.shutdown_command_elapsed,
            "confirmed_wall": self.confirmed_wall,
            "confirmed_elapsed_seconds": self.confirmed_elapsed,
            "logs": [r.to_dict() for r in self.logs],
        }


@dataclass
class StorageState:
    id: str = STORAGE_ID
    name: str = STORAGE_NAME
    kind: str = "shared_storage"
    ack_delay_seconds: float = 1.0
    phase: str = STORAGE_IDLE
    command_wall: str | None = None
    command_elapsed: float | None = None
    confirmed_wall: str | None = None
    confirmed_elapsed: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "kind": self.kind,
            "phase": self.phase,
            "ack_delay_seconds": self.ack_delay_seconds,
            "command_wall": self.command_wall,
            "command_elapsed_seconds": self.command_elapsed,
            "confirmed_wall": self.confirmed_wall,
            "confirmed_elapsed_seconds": self.confirmed_elapsed,
        }


@dataclass
class Drill:
    id: str
    config: DrillConfigIn
    created_wall: str
    volume: VolumeStore
    phase: str = PHASE_READY
    outage_wall: str | None = None
    outage_mono: float | None = None
    deadline_wall: str | None = None
    deadline_mono: float | None = None
    hosts: dict[str, HostState] = field(default_factory=dict)
    storage: StorageState = field(default_factory=StorageState)
    events: list[Event] = field(default_factory=list)
    late_receipts: list[dict[str, Any]] = field(default_factory=list)
    unconfirmed_devices: list[dict[str, Any]] = field(default_factory=list)
    failure_reason: str | None = None
    terminal: bool = False
    terminal_event: asyncio.Event = field(default_factory=asyncio.Event)
    all_hosts_confirmed_event: asyncio.Event = field(default_factory=asyncio.Event)
    storage_confirmed_event: asyncio.Event = field(default_factory=asyncio.Event)
    orchestrator_task: asyncio.Task[None] | None = None
    watchdog_task: asyncio.Task[None] | None = None
    storage_task: asyncio.Task[None] | None = None
    host_tasks: list[asyncio.Task[None]] = field(default_factory=list)
    late_tasks: list[asyncio.Task[None]] = field(default_factory=list)
    # 截止瞬间各设备阶段快照（终判时冻结），对外设备状态以它为准。
    cutoff_snapshot: dict[str, dict[str, Any]] = field(default_factory=dict)
    # 终判由谁落定：watchdog / status_query / host_command_guard:* /
    # storage_command_guard / host_ack_arrival / storage_ack_arrival / list_query
    finalized_by: str | None = None
    _event_seq: itertools.count = field(default_factory=itertools.count)


class DrillManager:
    """管理全部演练实例及其后台协程（单进程、单事件循环）。"""

    def __init__(self, volume: VolumeStore):
        self.volume = volume
        self.drills: dict[str, Drill] = {}

    # ------------------------------------------------------------------ 基础

    def get(self, drill_id: str) -> Drill:
        drill = self.drills.get(drill_id)
        if drill is None:
            raise ApiError(404, "DRILL_NOT_FOUND", f"演练不存在: {drill_id}")
        return drill

    def list_summaries(self) -> list[dict[str, Any]]:
        summaries: list[dict[str, Any]] = []
        for d in self.drills.values():
            # 列表查询同样是裁决点：截止已到就先落定失败，避免列表仍显示 outage。
            self.ensure_cutoff_verdict(d, by="list_query")
            summaries.append(
                {
                    "id": d.id,
                    "phase": d.phase,
                    "terminal": d.terminal,
                    "finalized_by": d.finalized_by,
                    "created_wall": d.created_wall,
                    "outage_wall": d.outage_wall,
                    "accepted_log_count": sum(len(h.logs) for h in d.hosts.values()),
                    "persisted_log_count": sum(
                        1 for h in d.hosts.values() for r in h.logs if r.persisted
                    ),
                    "unconfirmed_count": len(d.unconfirmed_devices),
                    "ups_remaining_seconds": round(self.ups_remaining(d), 3),
                }
            )
        return summaries

    def add_event(
        self,
        drill: Drill,
        event_type: str,
        message: str,
        data: dict[str, Any] | None = None,
        *,
        elapsed: float | None = None,
    ) -> Event:
        if elapsed is None and drill.outage_mono is not None:
            elapsed = round(time.monotonic() - drill.outage_mono, 3)
        event = Event(
            seq=next(drill._event_seq),
            wall=now_iso(),
            type=event_type,
            message=message,
            elapsed=elapsed,
            data=data or {},
        )
        drill.events.append(event)
        return event

    def ups_remaining(self, drill: Drill) -> float:
        if drill.deadline_mono is None:
            return float(drill.config.ups_remaining_seconds)
        return max(0.0, drill.deadline_mono - time.monotonic())

    def deadline_reached(self, drill: Drill, *, now: float | None = None) -> bool:
        """供电截止（断电起算 ``ups_remaining_seconds``）是否已到。

        用单调时钟与 ``deadline_mono`` 直接比较，不依赖看门狗定时器是否
        已经被事件循环调度——服务卡顿只会推迟回调，不会移动截止时刻。
        """
        if drill.deadline_mono is None:
            return False
        if now is None:
            now = time.monotonic()
        return now >= drill.deadline_mono

    def ensure_cutoff_verdict(self, drill: Drill, *, by: str) -> bool:
        """截止已到且尚无终判时，立即按截止时状态终判失败。

        状态查询、列表、回执入库、指令下发前都调用它。返回
        ``drill.terminal``（调用方据此走“终判后”分支）。
        """
        if drill.terminal:
            return True
        if self.deadline_reached(drill):
            self._finalize_failure(
                drill, reason="ups_exhausted", finalized_by=by
            )
        return drill.terminal

    # ------------------------------------------------------------- 生命周期

    def create_drill(self, config: DrillConfigIn | None = None) -> Drill:
        cfg = config or DrillConfigIn()
        drill_id = "drill-" + uuid.uuid4().hex[:12]
        hosts: dict[str, HostState] = {}
        for host_id in HOST_IDS:
            hc: HostConfigIn = cfg.hosts.get(host_id) or HostConfigIn()
            hosts[host_id] = HostState(
                id=host_id,
                name=HOST_NAMES[host_id],
                unreachable=hc.unreachable,
                flush_delay_seconds=(
                    cfg.flush_delay_seconds
                    if hc.flush_delay_seconds is None
                    else hc.flush_delay_seconds
                ),
                ack_delay_seconds=(
                    cfg.shutdown_ack_delay_seconds
                    if hc.ack_delay_seconds is None
                    else hc.ack_delay_seconds
                ),
            )
        drill = Drill(
            id=drill_id,
            config=cfg,
            created_wall=now_iso(),
            volume=self.volume,
            hosts=hosts,
            storage=StorageState(ack_delay_seconds=cfg.storage_ack_delay_seconds),
        )
        self.drills[drill_id] = drill
        self.add_event(
            drill,
            "drill_created",
            f"演练 {drill_id} 已创建：市电正常，可向两台主机提交日志并调整参数。",
            {"config": cfg.model_dump()},
        )
        return drill

    def update_config(self, drill: Drill, config: DrillConfigIn) -> Drill:
        if drill.phase != PHASE_READY:
            raise ApiError(
                409,
                "CONFIG_LOCKED",
                "断电后演练参数已锁定，不能修改；请新建一次演练。",
            )
        drill.config = config
        for host_id, host in drill.hosts.items():
            hc = config.hosts.get(host_id) or HostConfigIn()
            host.unreachable = hc.unreachable
            host.flush_delay_seconds = (
                config.flush_delay_seconds
                if hc.flush_delay_seconds is None
                else hc.flush_delay_seconds
            )
            host.ack_delay_seconds = (
                config.shutdown_ack_delay_seconds
                if hc.ack_delay_seconds is None
                else hc.ack_delay_seconds
            )
        drill.storage.ack_delay_seconds = config.storage_ack_delay_seconds
        self.add_event(
            drill, "config_updated", "演练参数已更新。", {"config": config.model_dump()}
        )
        return drill

    def submit_log(self, drill: Drill, host_id: str, payload: LogIn) -> LogRecord:
        host = drill.hosts.get(host_id)
        if host is None:
            raise ApiError(
                404, "UNKNOWN_HOST", f"未知主机 id: {host_id}，只支持 {HOST_IDS}"
            )
        if drill.phase != PHASE_READY:
            # 核心规则：断电后主机拒收新日志。
            raise ApiError(
                409,
                "LOG_REJECTED_POWER_LOST",
                f"市电已中断（演练阶段 {drill.phase}），{host.name} 拒收新日志。",
            )
        record = LogRecord(
            seq=len(host.logs) + 1,
            host_id=host_id,
            level=payload.level,
            message=payload.message,
            accepted_wall=now_iso(),
            flush_delay_seconds=host.flush_delay_seconds,
        )
        host.logs.append(record)
        self.add_event(
            drill,
            "log_accepted",
            f"{host.name} 受理日志 #{record.seq}（{record.level}）：{record.message}",
            {
                "host_id": host_id,
                "seq": record.seq,
                "level": record.level,
                "message": record.message,
                "flush_delay_seconds": record.flush_delay_seconds,
            },
        )
        return record

    async def trigger_outage(self, drill: Drill) -> Drill:
        if drill.phase != PHASE_READY:
            raise ApiError(
                409,
                "OUTAGE_ALREADY_STARTED",
                f"断电流程已启动（当前阶段 {drill.phase}），不能重复触发。",
            )
        drill.phase = PHASE_OUTAGE
        drill.outage_mono = time.monotonic()
        drill.outage_wall = now_iso()
        drill.deadline_mono = drill.outage_mono + drill.config.ups_remaining_seconds
        drill.deadline_wall = _deadline_wall(drill.config.ups_remaining_seconds)
        self.add_event(
            drill,
            "power_outage",
            f"市电中断！UPS 接管供电，剩余 {drill.config.ups_remaining_seconds:g}s；"
            "两台主机即日起拒收新日志，先收尾已受理日志再关机。",
            {
                "ups_remaining_seconds": drill.config.ups_remaining_seconds,
                "deadline_wall": drill.deadline_wall,
            },
            elapsed=0.0,
        )
        drill.orchestrator_task = asyncio.create_task(self._orchestrate(drill))
        return drill

    # ------------------------------------------------------------- 编排协程

    async def _orchestrate(self, drill: Drill) -> None:
        drill.watchdog_task = asyncio.create_task(self._ups_watchdog(drill))
        try:
            drill.host_tasks = [
                asyncio.create_task(self._host_sequence(drill, host))
                for host in drill.hosts.values()
            ]

            hosts_waiter = asyncio.create_task(drill.all_hosts_confirmed_event.wait())
            terminal_waiter = asyncio.create_task(drill.terminal_event.wait())
            await asyncio.wait(
                {hosts_waiter, terminal_waiter},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for waiter in (hosts_waiter, terminal_waiter):
                if not waiter.done():
                    waiter.cancel()

            if drill.terminal:
                # UPS 看门狗或截止守卫已终判失败；主机协程继续跑完落盘，
                # 其关机指令会被截止守卫停发，回执走迟到记录。
                return

            # 闸门：两台主机都确认关机后，才下发存储停机指令。
            # _command_storage 内部再过一次截止守卫：卡顿恢复后若已过截止，
            # 指令停发并由守卫落定失败。
            if not self._command_storage(drill):
                return
            drill.storage_task = asyncio.create_task(self._storage_sequence(drill))

            storage_waiter = asyncio.create_task(drill.storage_confirmed_event.wait())
            terminal_waiter = asyncio.create_task(drill.terminal_event.wait())
            await asyncio.wait(
                {storage_waiter, terminal_waiter},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for waiter in (storage_waiter, terminal_waiter):
                if not waiter.done():
                    waiter.cancel()
            # 成功终判由 _ingest_storage_ack 在截止前完成；失败终判可由看门狗、
            # 状态查询懒裁决或回执/指令截止守卫任一路径落定（_finalize_failure 幂等）。
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # 编排异常也要让演练进入终态，避免 API 永久挂起
            self.add_event(
                drill, "orchestrator_error", f"编排器异常: {exc!r}", {"error": repr(exc)}
            )
            if not drill.terminal:
                self._finalize_failure(drill, reason="orchestrator_error")

    async def _ups_watchdog(self, drill: Drill) -> None:
        """UPS 时限到点即判失败；演练提前成功时 terminal_event 置位后正常退出。

        它只是截止裁决的执行者之一；读路径/回执/指令守卫也会用同一个
        截止时刻兜底，所以本任务被延迟或取消都不会让超时判定缺失。
        """
        try:
            await asyncio.wait_for(
                drill.terminal_event.wait(),
                timeout=drill.config.ups_remaining_seconds,
            )
        except asyncio.TimeoutError:
            self._finalize_failure(
                drill, reason="ups_exhausted", finalized_by="watchdog"
            )

    async def _host_sequence(self, drill: Drill, host: HostState) -> None:
        try:
            # 1) 收尾：把已受理日志逐条写入共享卷。
            host.phase = HOST_DRAINING
            self.add_event(
                drill,
                "host_draining",
                f"{host.name} 进入收尾：等待 {len(host.logs)} 条已受理日志写入共享卷。",
                {"host_id": host.id, "pending_logs": len(host.logs)},
            )
            for record in host.logs:
                if record.persisted:
                    continue
                await asyncio.sleep(record.flush_delay_seconds)
                # 先盖落盘时间戳再构造卷记录，保证写入 JSONL 的 persisted_at
                # 与 API 内存状态一致（真实 append+fsync 在工作线程完成）。
                record.persisted_wall = now_iso()
                record.elapsed_persisted = self._elapsed(drill)
                payload = record.volume_record(drill.id)
                path = await asyncio.to_thread(
                    self.volume.append_record,
                    drill.id,
                    host.id,
                    payload,
                )
                record.persisted = True
                record.volume_path = str(path.relative_to(self.volume.root))
                self.add_event(
                    drill,
                    "log_persisted",
                    f"{host.name} 日志 #{record.seq} 已落盘：{record.volume_path}",
                    {
                        "host_id": host.id,
                        "seq": record.seq,
                        "path": record.volume_path,
                        "message": record.message,
                    },
                    elapsed=record.elapsed_persisted,
                )

            # 2) 日志全部落盘后才关机。下发前再过一次供电截止守卫：
            #    慢落盘若已越过 UPS 时限（演练可能已由看门狗/查询路径判失败），
            #    停发关机指令，只记录 suppressed 事件，主机阶段保持截止快照。
            if not self._issue_host_shutdown_command(drill, host):
                return

            if host.unreachable:
                self.add_event(
                    drill,
                    "host_unreachable",
                    f"{host.name} 失联：供电窗口内无关机回执；另一台主机不受影响，照常收尾。",
                    {"host_id": host.id},
                )
                # 终判后再模拟一条迟到回执，专门验证“不改判”。
                drill.late_tasks.append(
                    asyncio.create_task(self._simulate_late_receipt(drill, host))
                )
                return

            await asyncio.sleep(host.ack_delay_seconds)
            self._ingest_host_ack(drill, host, source="shutdown_ack")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.add_event(
                drill,
                "host_sequence_error",
                f"{host.name} 收尾协程异常: {exc!r}",
                {"host_id": host.id, "error": repr(exc)},
            )

    async def _simulate_late_receipt(self, drill: Drill, host: HostState) -> None:
        """失联主机：等演练终判后，模拟一条姗姗来迟的关机回执。"""
        try:
            await drill.terminal_event.wait()
            await asyncio.sleep(drill.config.late_ack_delay_seconds)
            self._ingest_host_ack(drill, host, source="simulated_late_ack")
        except asyncio.CancelledError:
            raise

    def _ingest_host_ack(
        self, drill: Drill, host: HostState, *, source: str
    ) -> None:
        # 以截止时刻为唯一裁决线：先确保截止终判已落定（本回执也可能是
        # 首个发现截止的路径），再决定受理还是登记迟到。
        self.ensure_cutoff_verdict(
            drill, by=f"host_ack_arrival:{host.id}"
        )
        # 终判/截止后的回执一律只记录、不改判、不触发后续指令。
        if drill.terminal:
            arrival_elapsed = self._elapsed(drill) or 0.0
            cutoff_elapsed = float(drill.config.ups_remaining_seconds)
            receipt = {
                "device_id": host.id,
                "device_name": host.name,
                "kind": "log_host",
                "source": source,
                "received_wall": now_iso(),
                "elapsed_seconds_since_outage": arrival_elapsed,
                "cutoff_elapsed_seconds": cutoff_elapsed,
                "late_by_seconds": round(max(0.0, arrival_elapsed - cutoff_elapsed), 3),
                "arrival_at_or_after_deadline": self.deadline_reached(drill),
                "verdict_at_receipt": drill.phase,
                "note": "回执送达时已过供电截止（或演练已终判），仅记录为迟到回执，"
                "不改变截止时结论与设备状态。",
            }
            drill.late_receipts.append(receipt)
            self.add_event(
                drill,
                "late_ack_ignored",
                f"收到 {host.name} 的关机回执（来源 {source}，t+{arrival_elapsed:.2f}s，"
                f"晚于截止 t+{cutoff_elapsed:g}s），演练结论为 {drill.phase}；"
                "该回执登记为迟到回执，不改判。",
                {"host_id": host.id, "receipt": receipt},
                elapsed=arrival_elapsed,
            )
            return

        host.phase = HOST_CONFIRMED
        host.confirmed_wall = now_iso()
        host.confirmed_elapsed = self._elapsed(drill)
        self.add_event(
            drill,
            "host_confirmed",
            f"{host.name} 已确认关机（断电后 t+{host.confirmed_elapsed:.2f}s）。",
            {
                "host_id": host.id,
                "confirmed_elapsed_seconds": host.confirmed_elapsed,
                "source": source,
            },
        )
        if all(h.phase == HOST_CONFIRMED for h in drill.hosts.values()):
            drill.all_hosts_confirmed_event.set()

    def _issue_host_shutdown_command(
        self, drill: Drill, host: HostState
    ) -> bool:
        """日志全部落盘后向主机下发关机指令。

        返回是否实际下发。供电截止已到或演练已终判时停发，并登记
        ``shutdown_command_suppressed`` 事件；设备阶段维持截止快照。
        """
        if drill.terminal or self.deadline_reached(drill):
            if not drill.terminal:
                self._finalize_failure(
                    drill,
                    reason="ups_exhausted",
                    finalized_by=f"host_command_guard:{host.id}",
                )
            self.add_event(
                drill,
                "shutdown_command_suppressed",
                f"{host.name} 的已受理日志已全部落盘，但 UPS 供电时限"
                f"（断电起 {drill.config.ups_remaining_seconds:g}s）已到，"
                "按规程停发该主机关机指令；其截止时状态计入失败清单。",
                {
                    "device_id": host.id,
                    "reason": "ups_deadline_reached",
                    "cutoff_elapsed_seconds": drill.config.ups_remaining_seconds,
                    "phase_at_suppression": host.phase,
                },
            )
            return False

        host.phase = HOST_SHUTTING_DOWN
        host.shutdown_command_wall = now_iso()
        host.shutdown_command_elapsed = self._elapsed(drill)
        self.add_event(
            drill,
            "host_shutdown_command",
            f"日志已全部落盘，向 {host.name} 下发关机指令"
            f"（模拟回执延迟 {host.ack_delay_seconds:g}s，失联={host.unreachable}）。",
            {
                "host_id": host.id,
                "ack_delay_seconds": host.ack_delay_seconds,
                "unreachable": host.unreachable,
            },
            elapsed=host.shutdown_command_elapsed,
        )
        return True

    def _command_storage(self, drill: Drill) -> bool:
        """双主机闸门满足后下发共享存储停机指令；返回是否实际下发。

        下发前再过截止守卫：电耗尽（含事件循环卡顿后恢复、看门狗尚未
        运行的竞态）时停发存储指令并落定失败。
        """
        storage = drill.storage
        if drill.terminal or self.deadline_reached(drill):
            if not drill.terminal:
                self._finalize_failure(
                    drill,
                    reason="ups_exhausted",
                    finalized_by="storage_command_guard",
                )
            self.add_event(
                drill,
                "shutdown_command_suppressed",
                f"两台日志主机虽已确认，但 UPS 供电时限"
                f"（断电起 {drill.config.ups_remaining_seconds:g}s）已到，"
                "停发共享存储停机指令；存储按截止时状态计入失败清单。",
                {
                    "device_id": storage.id,
                    "reason": "ups_deadline_reached",
                    "cutoff_elapsed_seconds": drill.config.ups_remaining_seconds,
                    "phase_at_suppression": storage.phase,
                },
            )
            return False

        storage.phase = STORAGE_COMMANDED
        storage.command_wall = now_iso()
        storage.command_elapsed = self._elapsed(drill)
        self.add_event(
            drill,
            "storage_shutdown_command",
            "两台日志主机均已确认关机，闸门满足：下发共享存储停机指令。",
            {
                "storage_id": storage.id,
                "ack_delay_seconds": storage.ack_delay_seconds,
                "command_elapsed_seconds": storage.command_elapsed,
            },
            elapsed=storage.command_elapsed,
        )
        return True

    async def _storage_sequence(self, drill: Drill) -> None:
        try:
            await asyncio.sleep(drill.storage.ack_delay_seconds)
            self._ingest_storage_ack(drill)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.add_event(
                drill,
                "storage_sequence_error",
                f"存储收尾协程异常: {exc!r}",
                {"error": repr(exc)},
            )

    def _ingest_storage_ack(self, drill: Drill) -> None:
        storage = drill.storage
        # 关键竞态修复：卡顿恢复后，存储回执回调可能先于看门狗运行。
        # 这里只认真实截止时刻——已过截止就先落定失败，回执只登记迟到，
        # 绝不能因为 terminal 标志还没被看门狗置位而触发成功。
        self.ensure_cutoff_verdict(drill, by="storage_ack_arrival")
        if drill.terminal:
            arrival_elapsed = self._elapsed(drill) or 0.0
            cutoff_elapsed = float(drill.config.ups_remaining_seconds)
            receipt = {
                "device_id": storage.id,
                "device_name": storage.name,
                "kind": "shared_storage",
                "source": "storage_ack",
                "received_wall": now_iso(),
                "elapsed_seconds_since_outage": arrival_elapsed,
                "cutoff_elapsed_seconds": cutoff_elapsed,
                "late_by_seconds": round(max(0.0, arrival_elapsed - cutoff_elapsed), 3),
                "arrival_at_or_after_deadline": self.deadline_reached(drill),
                "verdict_at_receipt": drill.phase,
                "note": "存储回执送达时已过供电截止（或演练已终判），仅记录为迟到回执，"
                "不改变截止时结论与设备状态。",
            }
            drill.late_receipts.append(receipt)
            self.add_event(
                drill,
                "late_ack_ignored",
                f"收到 {storage.name} 的关机回执（t+{arrival_elapsed:.2f}s，"
                f"晚于截止 t+{cutoff_elapsed:g}s），但演练已判定为 {drill.phase}；"
                "迟到回执不改判，存储状态以截止时为准。",
                {"receipt": receipt},
                elapsed=arrival_elapsed,
            )
            return

        storage.phase = STORAGE_CONFIRMED
        storage.confirmed_wall = now_iso()
        storage.confirmed_elapsed = self._elapsed(drill)
        drill.storage_confirmed_event.set()
        self.add_event(
            drill,
            "storage_confirmed",
            f"{storage.name} 已确认关机（断电后 t+{storage.confirmed_elapsed:.2f}s）。",
            {"confirmed_elapsed_seconds": storage.confirmed_elapsed},
        )
        self._finalize_success(drill)

    # ------------------------------------------------------------- 终判

    def _finalize_success(self, drill: Drill) -> None:
        if drill.terminal:
            return
        drill.phase = PHASE_SUCCEEDED
        drill.terminal = True
        drill.unconfirmed_devices = []
        remaining = self.ups_remaining(drill)
        drill.terminal_event.set()
        self.add_event(
            drill,
            "drill_succeeded",
            f"演练成功：两台日志主机与共享存储均在 UPS 供电耗尽前确认关机，"
            f"判胜时 UPS 尚余 {remaining:.2f}s。",
            {"ups_remaining_seconds": round(remaining, 3)},
        )

    def _finalize_failure(
        self, drill: Drill, *, reason: str, finalized_by: str = "watchdog"
    ) -> None:
        if drill.terminal:
            return
        drill.phase = PHASE_FAILED
        drill.terminal = True
        drill.failure_reason = reason
        drill.finalized_by = finalized_by
        # 冻结截止瞬间的设备阶段：此后后台协程继续落盘或迟到回执到达，
        # 都不再改变对外报告的设备状态（drill_dict 用快照覆盖 phase）。
        drill.cutoff_snapshot = {
            host.id: {
                "device_id": host.id,
                "name": host.name,
                "phase": host.phase,
                "shutdown_command_elapsed_seconds": host.shutdown_command_elapsed,
                "confirmed_elapsed_seconds": host.confirmed_elapsed,
                "captured_elapsed_seconds": self._elapsed(drill),
            }
            for host in drill.hosts.values()
        }
        drill.cutoff_snapshot[STORAGE_ID] = {
            "device_id": drill.storage.id,
            "name": drill.storage.name,
            "phase": drill.storage.phase,
            "command_elapsed_seconds": drill.storage.command_elapsed,
            "confirmed_elapsed_seconds": drill.storage.confirmed_elapsed,
            "captured_elapsed_seconds": self._elapsed(drill),
        }
        unconfirmed: list[dict[str, Any]] = []
        for host in drill.hosts.values():
            if host.phase != HOST_CONFIRMED:
                if host.phase == HOST_ACCEPTING:
                    detail = "断电后未进入收尾（异常）"
                elif host.phase == HOST_DRAINING:
                    detail = "截止时日志仍在落盘，尚未完成关机（关机指令已停发）"
                elif host.unreachable:
                    detail = "主机失联，供电窗口内未收到关机确认"
                else:
                    detail = "已下发关机指令，但 UPS 耗尽前未收到确认"
                unconfirmed.append(
                    {
                        "device_id": host.id,
                        "name": host.name,
                        "kind": "log_host",
                        "state": host.phase,
                        "cutoff_state": host.phase,
                        "detail": detail,
                    }
                )
        storage = drill.storage
        if storage.phase != STORAGE_CONFIRMED:
            if storage.phase == STORAGE_IDLE:
                detail = "未下发存储停机指令：两台日志主机未全部确认关机（或截止时闸门未满足）"
            else:
                detail = "已下发存储停机指令，但 UPS 耗尽前未收到关机确认"
            unconfirmed.append(
                {
                    "device_id": storage.id,
                    "name": storage.name,
                    "kind": "shared_storage",
                    "state": storage.phase,
                    "cutoff_state": storage.phase,
                    "detail": detail,
                }
            )
        drill.unconfirmed_devices = unconfirmed
        drill.terminal_event.set()
        names = "、".join(item["name"] for item in unconfirmed) or "无"
        cutoff_elapsed = float(drill.config.ups_remaining_seconds)
        self.add_event(
            drill,
            "drill_failed",
            f"UPS 供电耗尽（断电起 t+{cutoff_elapsed:g}s 截止，终判来源 {finalized_by}），"
            f"演练失败：{len(unconfirmed)} 台设备未确认关机（{names}）。"
            "此后停发所有停机指令；到期及以后送达的回执只记录，不改判，设备状态以截止时为准。",
            {
                "reason": reason,
                "finalized_by": finalized_by,
                "cutoff_elapsed_seconds": cutoff_elapsed,
                "observed_elapsed_seconds": self._elapsed(drill),
                "unconfirmed_devices": unconfirmed,
                "cutoff_snapshot": drill.cutoff_snapshot,
                "ups_remaining_seconds": 0.0,
            },
            elapsed=cutoff_elapsed,
        )

    # ------------------------------------------------------------- 序列化/清理

    @staticmethod
    def _elapsed(drill: Drill) -> float | None:
        if drill.outage_mono is None:
            return None
        return round(time.monotonic() - drill.outage_mono, 3)

    def drill_dict(self, drill: Drill) -> dict[str, Any]:
        # 读路径即裁决点：截止已到而看门狗任务还没运行（被卡顿延迟/取消）时，
        # 这次状态查询就会把演练落定为 failed，并返回截止时未确认设备。
        self.ensure_cutoff_verdict(drill, by="status_query")

        hosts: dict[str, Any] = {}
        for hid, host in drill.hosts.items():
            hd = host.to_dict()
            snap = drill.cutoff_snapshot.get(hid)
            if drill.phase == PHASE_FAILED and snap is not None:
                # 终判后设备状态以截止快照为准，滞后协程/迟到回执不得改写。
                hd["cutoff_phase"] = snap["phase"]
                hd["phase"] = snap["phase"]
                hd["state_basis"] = "cutoff_at_ups_deadline"
            hosts[hid] = hd

        storage_dict = drill.storage.to_dict()
        storage_snap = drill.cutoff_snapshot.get(STORAGE_ID)
        if drill.phase == PHASE_FAILED and storage_snap is not None:
            storage_dict["cutoff_phase"] = storage_snap["phase"]
            storage_dict["phase"] = storage_snap["phase"]
            storage_dict["state_basis"] = "cutoff_at_ups_deadline"

        return {
            "id": drill.id,
            "phase": drill.phase,
            "terminal": drill.terminal,
            "failure_reason": drill.failure_reason,
            "finalized_by": drill.finalized_by,
            "created_wall": drill.created_wall,
            "outage_wall": drill.outage_wall,
            "deadline_wall": drill.deadline_wall,
            "config": drill.config.model_dump(),
            "ups": {
                "budget_seconds": drill.config.ups_remaining_seconds,
                "remaining_seconds": round(self.ups_remaining(drill), 3),
                "deadline_wall": drill.deadline_wall,
            },
            "cutoff": (
                {
                    "deadline_wall": drill.deadline_wall,
                    "deadline_elapsed_seconds": drill.config.ups_remaining_seconds,
                    "finalized_by": drill.finalized_by,
                    "snapshot": drill.cutoff_snapshot,
                }
                if drill.cutoff_snapshot
                else None
            ),
            "elapsed_seconds_since_outage": self._elapsed(drill),
            "hosts": hosts,
            "storage": storage_dict,
            "unconfirmed_devices": drill.unconfirmed_devices,
            "late_receipts": drill.late_receipts,
            "events": [event.to_dict() for event in drill.events],
        }

    async def aclose(self) -> None:
        """应用关闭时取消全部演练后台协程。"""
        tasks: list[asyncio.Task[Any]] = []
        for drill in self.drills.values():
            for task in (
                drill.orchestrator_task,
                drill.watchdog_task,
                drill.storage_task,
                *drill.host_tasks,
                *drill.late_tasks,
            ):
                if task is not None and not task.done():
                    tasks.append(task)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
