"""超时判定修复的回归测试。

覆盖本次修复的三条主线：

1. 慢落盘越过 UPS 截止：先报失败后仍补发主机关机指令（缺陷 A）。
   修复后：截止即终判 failed、清单含慢主机+存储、慢主机阶段冻结在
   ``draining``、h1 关机指令零下发、suppressed 事件留痕、慢日志仍落盘可查。
2. 超时任务（看门狗）还没运行时，状态查询本身就按截止时刻返回失败与
   截止时未确认设备（懒裁决，读路径即裁决点）。
3. 服务卡顿（同步阻塞事件循环）越过截止后，存储回执抢先/滞后到达都只能
   登记为迟到回执，绝不能触发成功；存储状态以截止时 ``commanded`` 为准。
"""

from __future__ import annotations

import asyncio
import json


async def _create_and_run(client, config: dict, logs: dict[str, list[tuple[str, str]]]) -> str:
    resp = await client.post("/api/drills", json=config)
    assert resp.status_code == 200, resp.text
    drill_id = resp.json()["id"]
    for host_id, entries in logs.items():
        for level, message in entries:
            r = await client.post(
                f"/api/drills/{drill_id}/hosts/{host_id}/logs",
                json={"message": message, "level": level},
            )
            assert r.status_code == 202, r.text
    r = await client.post(f"/api/drills/{drill_id}/power-outage")
    assert r.status_code == 200, r.text
    return drill_id


async def _get(client, drill_id: str) -> dict:
    r = await client.get(f"/api/drills/{drill_id}")
    assert r.status_code == 200, r.text
    return r.json()


async def _wait_terminal(client, drill_id: str, timeout: float = 8.0) -> dict:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    last = None
    while loop.time() < deadline:
        last = await _get(client, drill_id)
        if last["terminal"]:
            return last
        await asyncio.sleep(0.02)
    raise AssertionError(f"未终态: {json.dumps(last, ensure_ascii=False)[:800]}")


async def _wait_predicate(client, drill_id: str, predicate, timeout: float = 5.0) -> dict:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    last = None
    while loop.time() < deadline:
        last = await _get(client, drill_id)
        if predicate(last):
            return last
        await asyncio.sleep(0.03)
    raise AssertionError(f"条件未满足，最后状态: {json.dumps(last, ensure_ascii=False)[:1000]}")


SLOW_FLUSH_CONFIG = {
    "flush_delay_seconds": 0.02,
    "shutdown_ack_delay_seconds": 0.05,
    "storage_ack_delay_seconds": 0.05,
    "ups_remaining_seconds": 0.5,
    "late_ack_delay_seconds": 0.2,
    "hosts": {"h1": {"flush_delay_seconds": 1.1}},
}
SLOW_FLUSH_LOGS = {
    "h1": [("WARN", "慢落盘回归-H1-磁盘IO卡顿")],
    "h2": [("INFO", "慢落盘回归-H2-快速收尾")],
}


async def test_slow_flush_past_deadline_commands_suppressed_but_logs_persist(env):
    """缺陷 A 回归：慢落盘越限后不得再发 h1 关机指令；日志照样落共享卷。"""
    client = env["client"]
    volume = env["volume"]
    did = await _create_and_run(client, SLOW_FLUSH_CONFIG, SLOW_FLUSH_LOGS)

    d = await _wait_terminal(client, did)
    assert d["phase"] == "failed", json.dumps(d["events"], ensure_ascii=False, indent=2)
    assert d["failure_reason"] == "ups_exhausted"
    unconf = {u["device_id"]: u for u in d["unconfirmed_devices"]}
    assert set(unconf) == {"h1", "storage"}
    # 截止瞬间 h1 还在落盘；存储因闸门未开仍 idle
    assert unconf["h1"]["state"] == "draining"
    assert d["hosts"]["h1"]["phase"] == "draining"
    assert d["hosts"]["h1"]["cutoff_phase"] == "draining"
    assert d["hosts"]["h1"]["state_basis"] == "cutoff_at_ups_deadline"
    assert d["storage"]["phase"] == "idle"

    types_data = [(e["type"], e.get("data", {})) for e in d["events"]]
    assert not any(t == "host_shutdown_command" and data.get("host_id") == "h1"
                   for t, data in types_data)
    assert not any(t == "storage_shutdown_command" for t, _ in types_data)

    # 等慢日志（1.1s 延迟）真正落盘
    d = await _wait_predicate(
        client, did, lambda x: x["hosts"]["h1"]["persisted_log_count"] == 1, timeout=4.0
    )
    h1_log = d["hosts"]["h1"]["logs"][0]
    assert h1_log["persisted"] is True
    assert h1_log["elapsed_seconds_since_outage"] >= 1.0  # 落盘完成晚于 0.5s 截止

    # 落盘后的收尾动作：关机指令必须被停发，并留下 suppressed 事件；
    # 设备阶段仍冻结在截止时的 draining，终判与清单不变。
    d = await _wait_predicate(
        client,
        did,
        lambda x: any(
            e["type"] == "shutdown_command_suppressed"
            and e.get("data", {}).get("device_id") == "h1"
            for e in x["events"]
        ),
        timeout=3.0,
    )
    assert d["phase"] == "failed"
    assert d["hosts"]["h1"]["phase"] == "draining"
    assert d["hosts"]["h1"]["cutoff_phase"] == "draining"
    assert {u["device_id"] for u in d["unconfirmed_devices"]} == {"h1", "storage"}
    assert not any(
        e["type"] == "host_shutdown_command" and e.get("data", {}).get("host_id") == "h1"
        for e in d["events"]
    )
    suppressed = [
        e for e in d["events"]
        if e["type"] == "shutdown_command_suppressed" and e["data"]["device_id"] == "h1"
    ]
    assert suppressed and "停发" in suppressed[-1]["message"]

    # 共享卷磁盘回读：两条日志都在，慢主机日志内容与顺序可查
    r = await client.get(f"/api/drills/{did}/volume/logs")
    assert r.status_code == 200
    vd = r.json()
    assert vd["record_count"] == 2
    by_host = {f["host_id"]: f for f in vd["files"]}
    h1_messages = [rec["message"] for rec in by_host["h1"]["records"]]
    assert h1_messages == ["慢落盘回归-H1-磁盘IO卡顿"]
    # 写入卷的记录必须带真实落盘时间（不能是 null）
    assert by_host["h1"]["records"][0]["persisted_at"]
    assert by_host["h2"]["records"][0]["persisted_at"]
    jsonl = volume.root / "drills" / did / "h1.jsonl"
    assert jsonl.is_file() and "慢落盘回归-H1" in jsonl.read_text(encoding="utf-8")
    disk_line = jsonl.read_text(encoding="utf-8").strip().splitlines()[0]
    assert json.loads(disk_line)["persisted_at"]


async def test_status_query_finalizes_cutoff_even_if_watchdog_cancelled(env):
    """“超时任务还没运行”：取消看门狗后，GET 状态查询按截止时刻判失败。"""
    client = env["client"]
    manager = env["manager"]
    config = {
        "flush_delay_seconds": 0.02,
        "shutdown_ack_delay_seconds": 0.05,
        "storage_ack_delay_seconds": 0.05,
        "ups_remaining_seconds": 0.3,
        "late_ack_delay_seconds": 0.2,
        "hosts": {"h1": {"flush_delay_seconds": 0.9}},
    }
    did = await _create_and_run(
        client, config,
        {"h1": [("INFO", "看门狗缺席-H1")], "h2": [("INFO", "看门狗缺席-H2")]},
    )
    drill = manager.get(did)

    # 等编排器创建看门狗任务，然后在截止前取消它，模拟“超时任务还没运行”。
    loop = asyncio.get_running_loop()
    wait_deadline = loop.time() + 1.0
    while drill.watchdog_task is None and loop.time() < wait_deadline:
        await asyncio.sleep(0.01)
    assert drill.watchdog_task is not None
    drill.watchdog_task.cancel()
    await asyncio.gather(drill.watchdog_task, return_exceptions=True)

    # 越过 0.3s 截止（h1 落盘需 0.9s，仍在 draining）；期间不做任何查询。
    await asyncio.sleep(0.55)
    assert drill.terminal is False  # 没有看门狗，也没有其他裁决路径被触发

    d = await _get(client, did)  # 状态查询自身执行截止懒终判
    assert d["phase"] == "failed"
    assert d["terminal"] is True
    assert d["finalized_by"] == "status_query"
    assert d["cutoff"]["deadline_elapsed_seconds"] == 0.3
    unconf = {u["device_id"]: u for u in d["unconfirmed_devices"]}
    assert set(unconf) == {"h1", "storage"}
    assert unconf["h1"]["state"] == "draining"
    assert d["hosts"]["h1"]["phase"] == "draining"
    assert d["storage"]["phase"] == "idle"
    # 再次查询结论稳定，不重复产生终判事件
    d2 = await _get(client, did)
    assert d2["phase"] == "failed"
    assert [e["type"] for e in d2["events"]].count("drill_failed") == 1


async def test_stall_crossing_deadline_storage_receipt_is_late_never_success(env):
    """缺陷 B 回归：循环卡顿越过截止后送达的存储回执只能记迟到，不能判成功。"""
    client = env["client"]
    config = {
        "flush_delay_seconds": 0.02,
        "shutdown_ack_delay_seconds": 0.05,
        "storage_ack_delay_seconds": 0.7,
        "ups_remaining_seconds": 0.9,
        "late_ack_delay_seconds": 0.2,
        "hosts": {},
    }
    did = await _create_and_run(
        client, config,
        {"h1": [("INFO", "卡顿回归-H1")], "h2": [("INFO", "卡顿回归-H2")]},
    )
    # 等双主机确认、存储指令已下发（约 t+0.08），随后注入 0.9s 同步卡顿，
    # 使存储回执定时器（约 t+0.78 到期）与 UPS 截止（t+0.9）都在卡顿期间过期。
    await asyncio.sleep(0.25)
    r = await client.post(f"/api/drills/{did}/simulate-stall", json={"seconds": 0.9})
    assert r.status_code == 200, r.text
    stall_payload = r.json()
    assert stall_payload["injected"] is True
    after = stall_payload["after"]
    # 卡顿恢复后端点序列化状态时截止已过：立即是失败 + 仅存储未确认 + commanded
    assert after["phase"] == "failed"
    assert {u["device_id"] for u in after["unconfirmed_devices"]} == {"storage"}
    assert after["storage"]["phase"] == "commanded"
    assert after["storage"]["cutoff_phase"] == "commanded"

    # 排队的存储回执回调随后执行 -> 登记迟到回执
    d = await _wait_predicate(
        client, did,
        lambda x: any(r["device_id"] == "storage" for r in x["late_receipts"]),
        timeout=5.0,
    )
    receipts = [r for r in d["late_receipts"] if r["device_id"] == "storage"]
    assert len(receipts) == 1
    receipt = receipts[0]
    assert receipt["arrival_at_or_after_deadline"] is True
    assert receipt["late_by_seconds"] > 0
    assert receipt["cutoff_elapsed_seconds"] == 0.9

    # 终判与设备状态以截止为准：没有成功事件，存储永不 confirmed
    assert d["phase"] == "failed"
    assert d["storage"]["phase"] == "commanded"
    assert not any(e["type"] == "drill_succeeded" for e in d["events"])
    assert any(
        e["type"] == "late_ack_ignored" and e.get("data", {}).get("receipt", {}).get("device_id") == "storage"
        for e in d["events"]
    )
    # 双主机在截止前已正常确认，日志均已落盘
    assert d["hosts"]["h1"]["phase"] == "confirmed"
    assert d["hosts"]["h2"]["phase"] == "confirmed"
    rv = await client.get(f"/api/drills/{did}/volume/logs")
    assert rv.json()["record_count"] == 2


async def test_slow_flush_scenario_preset_runs_through_api(env):
    """内置 slow-flush 一键场景（/api/scenarios/slow-flush/run）端到端可用。"""
    client = env["client"]
    r = await client.get("/api/scenarios")
    assert r.status_code == 200 and "slow-flush" in r.json()
    r = await client.post("/api/scenarios/slow-flush/run", json={})
    assert r.status_code == 200, r.text
    did = r.json()["id"]
    d = await _wait_terminal(client, did, timeout=10)
    assert d["phase"] == "failed"
    assert {u["device_id"] for u in d["unconfirmed_devices"]} == {"h1", "storage"}
    d = await _wait_predicate(
        client, did,
        lambda x: x["hosts"]["h1"]["persisted_log_count"] >= 1
        and any(e["type"] == "shutdown_command_suppressed"
                and e.get("data", {}).get("device_id") == "h1" for e in x["events"]),
        timeout=5.0,
    )
    assert d["hosts"]["h1"]["phase"] == "draining"
    rv = await client.get(f"/api/drills/{did}/volume/logs")
    assert rv.json()["record_count"] == 2
