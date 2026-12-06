#!/usr/bin/env python3
"""通过 HTTP API 试跑 UPS 停电停机演练（仅依赖 Python 标准库）。

完整走查真实 API 流程：
  创建演练(带参数) -> 向 h1/h2 提交日志 -> 触发断电 -> 轮询事件流
  -> 验证终判/未确认设备/迟到回执 -> 回读共享卷 JSONL -> 给出 PASS/FAIL。

场景：
  normal           正常停机全链路成功
  lost-contact     h2 失联超时，闸门不开，h2 迟到回执不改判
  storage-timeout  存储回执慢于 UPS，仅存储未确认
  slow-flush       【超时判定修复回归】h1 慢落盘越过截止：失败后停发 h1 指令，
                   截止状态冻结在 draining，慢日志仍落盘可查
  stall-receipt    【卡顿竞态修复回归】故障注入 0.9s 事件循环卡顿越过截止：
                   状态查询即判失败，存储回执只登记迟到，绝不触发成功
  all              依次跑全部 5 个场景

用法：
  python3 scripts/api_drill.py normal [--base http://127.0.0.1:8000]
  python3 scripts/api_drill.py slow-flush
  python3 scripts/api_drill.py stall-receipt
  python3 scripts/api_drill.py all
也可用环境变量 API_BASE 指定地址。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from typing import Any

DEFAULT_BASE = os.environ.get("API_BASE", "http://127.0.0.1:8000").rstrip("/")

SCENARIOS: dict[str, dict[str, Any]] = {
    "normal": {
        "title": "正常停机：双主机落盘+回执 → 存储确认 → UPS 内成功",
        "config": {
            "flush_delay_seconds": 0.3,
            "shutdown_ack_delay_seconds": 0.7,
            "storage_ack_delay_seconds": 0.7,
            "ups_remaining_seconds": 12.0,
            "late_ack_delay_seconds": 1.0,
            "hosts": {},
        },
        "logs": {
            "h1": [
                ("INFO", "计费系统日志 A-001：电费结算批次开始"),
                ("WARN", "计费系统日志 A-002：UPS 负载 62%"),
            ],
            "h2": [
                ("INFO", "网关访问日志 B-001：对账请求 200 OK"),
                ("ERROR", "网关访问日志 B-002：共享卷写入重试后成功"),
            ],
        },
        "expect_phase": "succeeded",
        "expect_unconfirmed": set(),
        "expect_host_phases": {"h1": "confirmed", "h2": "confirmed"},
        "expect_storage_phase": "confirmed",
        "forbidden_command_devices": [],
        "expect_suppressed_devices": [],
        "wait_late_seconds": 0.0,
        "volume_wait_seconds": 2.0,
    },
    "lost-contact": {
        "title": "失联超时：h2 失联，h1 照常收尾；闸门不开；UPS 耗尽判失败并列设备；迟到回执不改判",
        "config": {
            "flush_delay_seconds": 0.25,
            "shutdown_ack_delay_seconds": 0.6,
            "storage_ack_delay_seconds": 0.6,
            "ups_remaining_seconds": 4.0,
            "late_ack_delay_seconds": 1.0,
            "hosts": {"h2": {"unreachable": True}},
        },
        "logs": {
            "h1": [
                ("INFO", "h1 日志 C-001：核心库增量备份完成"),
                ("INFO", "h1 日志 C-002：已等待共享卷落盘队列清空"),
            ],
            "h2": [
                ("INFO", "h2 日志 D-001：采集缓存 128 条待写"),
                ("WARN", "h2 日志 D-002：管理通道心跳丢失（模拟失联）"),
            ],
        },
        "expect_phase": "failed",
        "expect_unconfirmed": {"h2", "storage"},
        "expect_host_phases": {"h1": "confirmed", "h2": "!confirmed"},
        "expect_storage_phase": "idle",
        "forbidden_command_devices": [],
        "expect_suppressed_devices": [],
        "wait_late_seconds": 4.0,
        "volume_wait_seconds": 2.0,
    },
    "storage-timeout": {
        "title": "存储超时：主机全确认，存储回执慢于 UPS → 仅存储未确认",
        "config": {
            "flush_delay_seconds": 0.08,
            "shutdown_ack_delay_seconds": 0.15,
            "storage_ack_delay_seconds": 2.5,
            "ups_remaining_seconds": 1.0,
            "late_ack_delay_seconds": 0.4,
            "hosts": {},
        },
        "logs": {
            "h1": [("INFO", "h1 日志 E-001：快速收尾")],
            "h2": [("INFO", "h2 日志 E-001：快速收尾")],
        },
        "expect_phase": "failed",
        "expect_unconfirmed": {"storage"},
        "expect_host_phases": {"h1": "confirmed", "h2": "confirmed"},
        "expect_storage_phase": "commanded",
        "forbidden_command_devices": [],
        "expect_suppressed_devices": [],
        "wait_late_seconds": 2.0,
        "volume_wait_seconds": 2.0,
    },
    "slow-flush": {
        "title": "慢落盘越限：h1 落盘 1.8s > UPS 1.2s；失败后停发 h1 指令，状态冻结 draining，日志仍落盘",
        "config": {
            "flush_delay_seconds": 0.05,
            "shutdown_ack_delay_seconds": 0.1,
            "storage_ack_delay_seconds": 0.1,
            "ups_remaining_seconds": 1.2,
            "late_ack_delay_seconds": 0.5,
            "hosts": {"h1": {"flush_delay_seconds": 1.8}},
        },
        "logs": {
            "h1": [
                ("WARN", "慢落盘 F-001：磁盘 IO 卡顿，收尾日志写入耗时超过供电窗口"),
            ],
            "h2": [
                ("INFO", "慢落盘 F-002：h2 独立快速落盘并确认关机"),
            ],
        },
        "expect_phase": "failed",
        "expect_unconfirmed": {"h1", "storage"},
        # 截止快照覆盖：h1 截止时仍在 draining，之后落盘完成也不得变成 shutting_down
        "expect_host_phases": {"h1": "draining", "h2": "confirmed"},
        "expect_storage_phase": "idle",
        "forbidden_command_devices": ["h1"],
        "expect_suppressed_devices": ["h1"],
        "wait_late_seconds": 0.0,
        # h1 慢日志约 t+1.8 才落盘，回读前轮询卷记录数
        "volume_wait_seconds": 4.0,
        "expect_volume_records": 2,
    },
}


def call(method: str, path: str, body: dict[str, Any] | None = None,
         base: str = DEFAULT_BASE, timeout: float = 10.0) -> tuple[int, Any]:
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}


def line(char: str = "=", n: int = 78) -> None:
    print(char * n)


def print_event(ev: dict[str, Any]) -> None:
    elapsed = ev.get("elapsed_seconds_since_outage")
    t = "  --  " if elapsed is None else f"t+{elapsed:5.2f}s"
    print(f"  {t}  [{ev['type']:<26}] {ev['message']}")


class Printer:
    def __init__(self) -> None:
        self.seen = 0

    def pump(self, did: str, base: str) -> dict[str, Any] | None:
        status, drill = call("GET", f"/api/drills/{did}", base=base)
        if status != 200:
            print(f"  !! 查询演练状态失败: HTTP {status} {drill}")
            return None
        for ev in drill["events"][self.seen:]:
            print_event(ev)
        self.seen = len(drill["events"])
        return drill


def run_scenario(name: str, base: str) -> bool:
    spec = SCENARIOS[name]
    line()
    print(f"场景: {name} — {spec['title']}")
    print(f"地址: {base}")
    line("-")

    status, health = call("GET", "/healthz", base=base)
    if status != 200:
        print(f"[FATAL] API 不可达: HTTP {status}，请先启动服务（docker compose up 或 uvicorn）")
        return False
    print(f"[1/6] 健康检查 OK: {health}")

    status, drill = call("POST", "/api/drills", spec["config"], base=base)
    if status != 200:
        print(f"[FATAL] 创建演练失败 HTTP {status}: {drill}")
        return False
    did = drill["id"]
    print(f"[2/6] 创建演练 {did}，参数: "
          f"flush={spec['config']['flush_delay_seconds']}s "
          f"host_ack={spec['config']['shutdown_ack_delay_seconds']}s "
          f"storage_ack={spec['config']['storage_ack_delay_seconds']}s "
          f"ups={spec['config']['ups_remaining_seconds']}s "
          f"hosts={json.dumps(spec['config']['hosts'], ensure_ascii=False)}")

    total_logs = 0
    for host_id, entries in spec["logs"].items():
        for level, message in entries:
            status, resp = call(
                "POST", f"/api/drills/{did}/hosts/{host_id}/logs",
                {"message": message, "level": level}, base=base,
            )
            if status != 202:
                print(f"[FATAL] 提交日志到 {host_id} 失败 HTTP {status}: {resp}")
                return False
            total_logs += 1
            print(f"[3/6] {host_id} 受理 #{resp['log']['seq']} [{level}] {message}")

    status, _ = call("POST", f"/api/drills/{did}/power-outage", base=base)
    if status != 200:
        print(f"[FATAL] 触发断电失败 HTTP {status}")
        return False
    print("[4/6] 已触发断电，开始轮询事件流 …")

    printer = Printer()
    drill = None
    deadline = time.time() + 30.0
    while time.time() < deadline:
        drill = printer.pump(did, base)
        if drill is not None and drill["terminal"]:
            break
        time.sleep(0.15)
    if drill is None or not drill.get("terminal"):
        print("[FATAL] 30s 内演练未进入终态")
        return False

    # 断电后/终态后提交日志必须被拒（409）。
    status, rejected = call(
        "POST", f"/api/drills/{did}/hosts/h1/logs",
        {"message": "断电后的新日志应被拒收"}, base=base,
    )
    code = (rejected.get("error") or {}).get("code")
    print(f"[5/6] 断电后提交日志 → HTTP {status} code={code} "
          f"（预期 409 LOG_REJECTED_POWER_LOST）")
    rejection_ok = status == 409 and code == "LOG_REJECTED_POWER_LOST"

    # 等待迟到回执出现（失联场景），并确认终判不变。
    late_ok = True
    if spec["wait_late_seconds"] > 0:
        late_deadline = time.time() + spec["wait_late_seconds"] + 3.0
        while time.time() < late_deadline:
            drill = printer.pump(did, base)
            if drill and drill["late_receipts"]:
                break
            time.sleep(0.2)
        drill = printer.pump(did, base) or drill
        print(f"      迟到回执 {len(drill.get('late_receipts', []))} 条: "
              f"{[r['device_id'] for r in drill.get('late_receipts', [])]}")
        late_ok = bool(drill.get("late_receipts")) and drill["phase"] == spec["expect_phase"]

    # 回读共享卷实际落盘日志；慢落盘场景下轮询直到记录数达到预期。
    expect_records = spec.get("expect_volume_records", total_logs)
    vol_wait = float(spec.get("volume_wait_seconds", 2.0))
    vol_deadline = time.time() + vol_wait
    volume: dict[str, Any] = {}
    status = 0
    while True:
        status, volume = call("GET", f"/api/drills/{did}/volume/logs", base=base)
        if status == 200 and volume.get("record_count", 0) >= expect_records:
            break
        if time.time() >= vol_deadline:
            break
        time.sleep(0.15)
    # 卷落盘与 suppressed/迟到事件在同一协程续跑中相邻产生，最后再拉一次状态。
    drill = printer.pump(did, base) or drill
    print(f"[6/6] 共享卷回读 HTTP {status}: root={volume.get('volume_root')} "
          f"files={volume.get('file_count')} records={volume.get('record_count')}"
          f"（预期 {expect_records}）")
    for f in volume.get("files", []):
        print(f"      📄 {f['path']}  ({f['record_count']} 条, {f['size_bytes']} B)")
        for rec in f["records"]:
            print(f"         - #{rec.get('seq')} [{rec.get('level')}] {rec.get('message')}")
    volume_ok = status == 200 and volume.get("record_count") == expect_records

    # 判定核对（阶段预期全部由场景规格驱动，支持 !confirmed 这种“非确认”断言）。
    got_ids = {u["device_id"] for u in drill["unconfirmed_devices"]}
    phase_ok = drill["phase"] == spec["expect_phase"]
    unconf_ok = got_ids == spec["expect_unconfirmed"]

    host_phase_results: list[tuple[str, str, str, bool]] = []
    host_phase_ok = True
    for hid, expected in spec["expect_host_phases"].items():
        actual = drill["hosts"][hid]["phase"]
        ok = (actual != "confirmed") if expected == "!confirmed" else (actual == expected)
        host_phase_results.append((hid, actual, expected, ok))
        host_phase_ok &= ok
    storage_actual = drill["storage"]["phase"]
    storage_ok = storage_actual == spec["expect_storage_phase"]

    event_pairs = [(e["type"], e.get("data", {})) for e in drill["events"]]
    forbidden_ok = True
    for dev in spec.get("forbidden_command_devices", []):
        hit = [
            t for t, data in event_pairs
            if t == "host_shutdown_command" and data.get("host_id") == dev
        ]
        if hit:
            forbidden_ok = False
            print(f"      !! 回归失败：{dev} 在终判前后仍出现关机指令事件 {hit}")
    suppressed_devices = {
        data.get("device_id")
        for t, data in event_pairs
        if t == "shutdown_command_suppressed"
    }
    suppressed_ok = set(spec.get("expect_suppressed_devices", [])) <= suppressed_devices

    line("-")
    print(f"终态 phase={drill['phase']}（预期 {spec['expect_phase']}） -> {'OK' if phase_ok else 'FAIL'}")
    print(f"未确认设备={sorted(got_ids)}（预期 {sorted(spec['expect_unconfirmed'])}） "
          f"-> {'OK' if unconf_ok else 'FAIL'}")
    for hid, actual, expected, ok in host_phase_results:
        print(f"主机 {hid} 阶段={actual}（预期 {expected}） -> {'OK' if ok else 'FAIL'}")
    print(f"存储状态={storage_actual}（预期 {spec['expect_storage_phase']}） -> {'OK' if storage_ok else 'FAIL'}")
    if spec.get("forbidden_command_devices"):
        print(f"截止后停发指定主机指令 {spec['forbidden_command_devices']} -> {'OK' if forbidden_ok else 'FAIL'}")
    if spec.get("expect_suppressed_devices"):
        print(f"suppressed 留痕设备={sorted(suppressed_devices)}（预期含 {spec['expect_suppressed_devices']}） "
              f"-> {'OK' if suppressed_ok else 'FAIL'}")
    late_rule_text = (
        "OK" if late_ok
        else ("OK（本场景无迟到回执等待）" if spec["wait_late_seconds"] == 0 else "FAIL")
    )
    print(f"断电后拒新日志 -> {'OK' if rejection_ok else 'FAIL'}；"
          f"共享卷记录数={volume.get('record_count')}/{expect_records} -> {'OK' if volume_ok else 'FAIL'}；"
          f"迟到回执规则 -> {late_rule_text}")

    checks = [phase_ok, unconf_ok, host_phase_ok, storage_ok, rejection_ok, volume_ok,
              forbidden_ok, suppressed_ok]
    if spec["wait_late_seconds"] > 0:
        checks.append(late_ok)
    passed = all(checks)
    line("=")
    print(f"场景 {name}: {'✅ PASS' if passed else '❌ FAIL'}")
    line("=")
    return passed


def run_stall_receipt(base: str) -> bool:
    """卡顿竞态专项：阻塞事件循环越过 UPS 截止后，存储回执只能迟到。"""
    name = "stall-receipt"
    line()
    print(f"场景: {name} — 服务卡顿越过截止，迟到存储回执不得触发成功")
    print(f"地址: {base}")
    line("-")

    status, health = call("GET", "/healthz", base=base)
    if status != 200:
        print(f"[FATAL] API 不可达: HTTP {status}，请先启动服务")
        return False
    print(f"[1/5] 健康检查 OK: {health.get('status')}")

    config = {
        "flush_delay_seconds": 0.02,
        "shutdown_ack_delay_seconds": 0.05,
        "storage_ack_delay_seconds": 0.7,
        "ups_remaining_seconds": 0.9,
        "late_ack_delay_seconds": 0.2,
        "hosts": {},
    }
    status, drill = call("POST", "/api/drills", config, base=base)
    if status != 200:
        print(f"[FATAL] 创建演练失败 HTTP {status}: {drill}")
        return False
    did = drill["id"]
    print(f"[2/5] 创建演练 {did}：UPS=0.9s，存储回执=0.7s（指令约 t+0.08 下发，"
          f"回执定时器约 t+0.78 到期）")
    for host_id, message in (("h1", "卡顿回归 H1：快速落盘"), ("h2", "卡顿回归 H2：快速落盘")):
        status, resp = call(
            "POST", f"/api/drills/{did}/hosts/{host_id}/logs",
            {"message": message, "level": "INFO"}, base=base,
        )
        if status != 202:
            print(f"[FATAL] 提交日志失败 HTTP {status}: {resp}")
            return False

    status, _ = call("POST", f"/api/drills/{did}/power-outage", base=base)
    if status != 200:
        print(f"[FATAL] 触发断电失败 HTTP {status}")
        return False
    print("[3/5] 已断电；等待 0.25s 让双主机确认并下发存储指令 …")
    time.sleep(0.25)

    print("[4/5] 调用故障注入接口：服务端同步阻塞事件循环 0.9s（t+0.25 → t+1.15，"
          "越过 t+0.9 截止；看门狗/回执回调均被卡住）…")
    t0 = time.time()
    status, stall = call(
        "POST", f"/api/drills/{did}/simulate-stall",
        {"seconds": 0.9}, base=base, timeout=20.0,
    )
    wall = time.time() - t0
    if status != 200 or not stall.get("injected"):
        print(f"[FATAL] 卡顿注入失败 HTTP {status}: {stall}")
        return False
    after = stall.get("after") or {}
    print(f"      注入请求返回（客户端侧耗时 {wall:.2f}s）；阻塞结束后状态查询即时裁决：")
    print(f"      phase={after.get('phase')} finalized_by={after.get('finalized_by')} "
          f"unconfirmed={[u['device_id'] for u in after.get('unconfirmed_devices', [])]} "
          f"storage={ (after.get('storage') or {}).get('phase') }")

    printer = Printer()
    # pump 会增量打印事件流（seen 从 0 开始，首次打印完整时间线）。
    drill = printer.pump(did, base) or after

    # 卡顿恢复后，排队的存储回执回调执行 -> 应登记迟到回执。
    late_ok = False
    deadline = time.time() + 6.0
    while time.time() < deadline:
        drill = printer.pump(did, base)
        if drill and any(r["device_id"] == "storage" for r in drill["late_receipts"]):
            late_ok = True
            break
        time.sleep(0.15)
    drill = printer.pump(did, base) or drill

    status, volume = call("GET", f"/api/drills/{did}/volume/logs", base=base)
    print(f"[5/5] 共享卷回读 records={volume.get('record_count')}/2 HTTP {status}")

    receipts = [r for r in drill.get("late_receipts", []) if r["device_id"] == "storage"]
    receipt = receipts[-1] if receipts else {}
    phase_ok = drill["phase"] == "failed"
    verdict_source_ok = after.get("phase") == "failed" and after.get("finalized_by") == "status_query"
    unconf_ok = {u["device_id"] for u in drill["unconfirmed_devices"]} == {"storage"}
    storage_frozen_ok = drill["storage"]["phase"] == "commanded"
    no_success_ok = not any(e["type"] == "drill_succeeded" for e in drill["events"])
    receipt_ok = (
        late_ok
        and receipt.get("arrival_at_or_after_deadline") is True
        and float(receipt.get("late_by_seconds", 0)) > 0
        and drill["phase"] == "failed"
        and drill["storage"]["phase"] != "confirmed"
    )
    volume_ok = status == 200 and volume.get("record_count") == 2

    line("-")
    print(f"卡顿结束后查询即失败（看门狗回调尚未运行） -> {'OK' if verdict_source_ok else 'FAIL'}")
    print(f"最终 phase=failed -> {'OK' if phase_ok else 'FAIL'}；"
          f"未确认设备={[u['device_id'] for u in drill['unconfirmed_devices']]} -> {'OK' if unconf_ok else 'FAIL'}")
    print(f"存储状态冻结在 commanded（未被迟到回执改成 confirmed） -> {'OK' if storage_frozen_ok else 'FAIL'}")
    print(f"全程无 drill_succeeded 事件 -> {'OK' if no_success_ok else 'FAIL'}")
    if receipt:
        print(f"存储迟到回执：arrival=t+{receipt.get('elapsed_seconds_since_outage')}s "
              f"cutoff=t+{receipt.get('cutoff_elapsed_seconds')}s "
              f"late_by={receipt.get('late_by_seconds')}s "
              f"after_deadline={receipt.get('arrival_at_or_after_deadline')} -> {'OK' if receipt_ok else 'FAIL'}")
    else:
        print("存储迟到回执未出现 -> FAIL")
    print(f"共享卷两条快速日志均落盘 -> {'OK' if volume_ok else 'FAIL'}")
    passed = all([verdict_source_ok, phase_ok, unconf_ok, storage_frozen_ok,
                  no_success_ok, receipt_ok, volume_ok])
    line("=")
    print(f"场景 {name}: {'✅ PASS' if passed else '❌ FAIL'}")
    line("=")
    return passed


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="UPS 停机演练 API 试跑脚本")
    parser.add_argument(
        "scenario",
        choices=[*SCENARIOS, "stall-receipt", "all"],
        help="场景名：%s 或 all" % ", ".join([*SCENARIOS, "stall-receipt"]),
    )
    parser.add_argument("--base", default=DEFAULT_BASE, help="API 基址（默认 $API_BASE 或 127.0.0.1:8000）")
    args = parser.parse_args(argv)

    if args.scenario == "all":
        names: list[str] = [*SCENARIOS, "stall-receipt"]
        results = [
            (name, run_scenario(name, args.base) if name in SCENARIOS
             else run_stall_receipt(args.base))
            for name in names
        ]
    elif args.scenario == "stall-receipt":
        results = [("stall-receipt", run_stall_receipt(args.base))]
    else:
        results = [(args.scenario, run_scenario(args.scenario, args.base))]
    print("\n汇总:")
    for name, ok in results:
        print(f"  {'PASS' if ok else 'FAIL'}  {name}")
    return 0 if all(ok for _, ok in results) else 1


if __name__ == "__main__":
    sys.exit(main())
