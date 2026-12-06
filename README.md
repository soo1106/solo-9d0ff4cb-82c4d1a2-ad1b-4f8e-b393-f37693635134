# UPS 停电停机演练（FastAPI + Docker Compose）

机房停电应急演练系统：值班员趁 UPS 还有电，按规程停掉**两台日志主机（h1/h2）**和**共用存储（storage）**。
本项目用 FastAPI 把整套流程做成可通过 API 试跑、可自动自测的演练环境，日志真实写入一个共享卷目录（Compose 命名卷）。

- 技术栈：FastAPI + Pydantic v2 + asyncio 状态机 + 原生 JS 看板；无外部服务依赖、无数据库。
- 交付形态：`docker compose up --build` 一键启动；也可本地 uvicorn 直跑。
- 自测：`pytest` **11 个用例全绿**（含 4 个本次超时判定修复的回归用例）；`scripts/api_drill.py all` 对真实 HTTP 服务跑通 **5 个场景全部 PASS**（原 normal/lost-contact/storage-timeout + 新增 slow-flush/stall-receipt）。
- **本次修复（超时判定）**：以“断电起算的单调时钟截止时刻”为唯一裁决线——到点即停发所有主机/存储停机指令；状态查询在看门狗未运行时也会懒裁决返回失败与**截止时**未确认设备；到期及以后送达的回执只记迟到，终判与设备状态冻结在截止快照。两个原始缺陷（慢落盘后仍发关机指令、卡顿后迟到存储回执触发成功）均先复现、后修复并实测回归。详见第 6、7 节。

---

## 1. 业务规则与实现映射

| 需求（题目） | 实现位置 | 行为 |
| --- | --- | --- |
| 向两台主机提交日志 | `POST /api/drills/{id}/hosts/{h1\|h2}/logs` | 仅 `ready`（断电前）受理，返回 202 与记录序号 |
| 设置落盘延迟、关机回执延迟、主机失联、UPS 剩余供电时间 | `POST /api/drills` / `PUT .../config` 的 `DrillConfigIn` | 全局参数 + `hosts.h1/h2` 单机覆盖；单位秒、支持小数 |
| 断电后主机拒收新日志 | `engine.DrillManager.submit_log` + 路由 | 阶段非 `ready` 一律 `409 LOG_REJECTED_POWER_LOST`（终态后重复断电/改参同样 409） |
| 各自等已受理日志写入共享卷再关机 | `engine._host_sequence` | 断电后每台主机先按受理顺序逐条 `sleep(flush_delay)` → 追加 JSONL + `fsync`；全部落盘后才发关机指令 |
| 一台失联，另一台照常收尾 | `HostState.unreachable` 分支 | 失联主机窗口内无回执；另一台协程独立并行，正常落盘、回执、`confirmed` |
| 两台主机都确认后才能下发存储停机指令 | `_orchestrate` + `all_hosts_confirmed_event` 闸门 | 编排器等待双确认事件后才调用 `_command_storage`；失联场景下该事件永不置位，存储指令永不发出 |
| 供电时限从断电起算，电耗尽即停发所有主机/存储停机指令 | `deadline_mono = outage_mono + ups_remaining`；`deadline_reached()` + `_issue_host_shutdown_command` / `_command_storage` 截止守卫 | 主机关机指令在“日志落盘后、下发前”复查截止；慢落盘越过时限时指令零下发，留 `shutdown_command_suppressed` 事件；存储指令在双主机闸门后同样复查 |
| 到点时存储（或主机）仍未确认 → 失败并列出**到期时**未确认设备，即使超时任务还没运行 | `DrillManager.ensure_cutoff_verdict`；`drill_dict`（GET）、`list_summaries`、回执入库、指令守卫都是裁决点；`_ups_watchdog` 只是执行者之一 | 任一代码路径发现 `monotonic() >= deadline` 且未终判，立即 `_finalize_failure(reason="ups_exhausted", finalized_by=...)`；`GET /api/drills/{id}` 因此不依赖看门狗是否被调度 |
| 终判和设备状态以截止时为准 | `Drill.cutoff_snapshot` + `drill_dict` 快照覆盖 | 终判瞬间冻结各设备 phase；响应中失败演练的 `hosts.*.phase`/`storage.phase` 取快照值并带 `cutoff_phase`、`state_basis="cutoff_at_ups_deadline"`；后续落盘计数仍如实增长 |
| 到期及以后送达的回执只记入迟到记录，绝不触发成功 | `_ingest_host_ack` / `_ingest_storage_ack` 先 `ensure_cutoff_verdict` 再按截止时刻分流 | 回执到达时刻 `>= deadline` 即入 `late_receipts`（含 `cutoff_elapsed_seconds`、`late_by_seconds`、`arrival_at_or_after_deadline`）与 `late_ack_ignored` 事件；卡顿恢复后回执回调先于看门狗运行也不会误判成功 |
| 服务短暂卡顿的可复现故障注入 | `POST /api/drills/{id}/simulate-stall`（`StallIn.seconds`） | 在事件循环线程同步 `time.sleep` 阻塞全部定时器/协程，用于端到端复现卡顿越限与回执竞态；`scripts/api_drill.py stall-receipt` 与 pytest 均用它实测 |
| 可查共享卷上实际落盘的日志 | `GET /api/drills/{id}/volume/logs`、`GET /api/volume/files` | 直接从磁盘 JSONL 回读（非内存），另可用 `docker compose exec` 查看卷文件；JSONL 内 `persisted_at` 为真实落盘时间 |
| Docker Compose 启动、从 API 试跑 | `Dockerfile`、`docker-compose.yml`、`scripts/api_drill.py`、看板 `/` | 命名卷 `shared-logs → /data/shared`；内置 **5** 个场景（normal/lost-contact/storage-timeout/slow-flush/stall-receipt），后两个为本次修复回归 |

### 状态机

```
            POST /drills(配置)        POST .../power-outage
  (无) ───────────────────────▶ ready ───────────────────────▶ outage
                                  │                                │
                                  │ 提交日志(202)                  ├─ 双主机+存储在 UPS 时限内确认 ─▶ succeeded
                                  │ 改参数(PUT)                    │
                                  │                                └─ UPS 看门狗到点 ────────────▶ failed
                                  ▼
                          断电后提交日志 → 409
```

`outage` 内部并行跑两条主机收尾协程；编排器在**双主机确认**后启动存储协程；一个 UPS 看门狗协程在 `ups_remaining_seconds` 后尝试终判失败。**但看门狗不是唯一裁决点**：截止时刻用单调时钟固定为 `outage_mono + ups_remaining_seconds`，状态查询、列表、回执入库、指令下发前都会调用 `ensure_cutoff_verdict` 兜底；`_finalize_failure` 幂等，终判时冻结 `cutoff_snapshot`。
所有后台协程都在同一 asyncio 事件循环内，状态迁移在同步段完成；截止比较与状态迁移之间没有 await，因此不存在“检查未到期、迁移时已过期”的交错。终判标志 + 截止快照是唯一裁决依据。

### 时序模型（便于设置参数）

- **供电时限从触发断电那一刻起算**（单调时钟），预算 = `ups_remaining_seconds`；API 实时返回 `ups.remaining_seconds`（到点钳为 0）与 `cutoff.deadline_elapsed_seconds`。
- 每条已受理日志的落盘耗时 = `flush_delay_seconds`（单机可用 `hosts.<id>.flush_delay_seconds` 覆盖），同主机日志按序串行写；落盘在工作线程做真实 append+fsync，模型延迟是写入前的模拟等待。
- 主机从下发关机指令到确认 = `ack_delay_seconds`（失联主机在窗口内不回执）。
- 存储从指令到确认 = `storage_ack_delay_seconds`。
- **截止判定用 `>=`**：回执在截止同一刻或之后送达即迟到；事件时间线里 `drill_failed` 的 `elapsed` 固定盖在截止点（预算值），而 `late_ack_ignored` 盖在实际送达时刻，并带 `late_by_seconds`。
- 失联主机在终判后 `late_ack_delay_seconds` 会产生一条模拟迟到回执，用于端到端验证“不改判”；慢到越过时限的可达主机回执、以及卡顿恢复后才被调度的存储回执，也被同一截止守卫登记为迟到。
- `POST /api/drills/{id}/simulate-stall {"seconds": N}` 在事件循环线程同步阻塞 N 秒，是专门复现“服务短暂卡顿”的故障注入开关（仅演练/自测用，`N≤10`）。

---

## 2. 目录结构

```
/workspace
├── app/
│   ├── main.py        # FastAPI 工厂、路由、CORS、一键场景预设、看板入口
│   ├── schemas.py     # Pydantic 配置/日志模型与参数校验
│   ├── engine.py      # 演练状态机、asyncio 编排、UPS 看门狗、迟到回执守卫
│   └── volume.py      # 共享卷 JSONL 追加(fsync)/磁盘回读/文件清单
├── static/
│   └── index.html     # 零依赖单页演练看板（参数表单、主机卡片、时间线、卷内容）
├── scripts/
│   ├── api_drill.py       # 纯标准库 API 试跑驱动（5 场景：normal/lost-contact/storage-timeout/slow-flush/stall-receipt/all）
│   └── run_api_drill.sh   # 包装脚本（默认 all）
├── tests/
│   ├── conftest.py            # 每测试独立 tmp 共享卷 + ASGI client
│   ├── test_drill.py          # 7 个基础用例（正常/失联超时/存储超时/拒收/校验/场景/看板）
│   └── test_timeout_fix.py    # 4 个超时判定修复回归（慢落盘停指令/看门狗缺席懒裁决/卡顿迟到回执/慢场景预设）
├── Dockerfile
├── docker-compose.yml
├── .dockerignore
├── requirements.txt          # 运行依赖
├── requirements-dev.txt      # 测试依赖
├── pytest.ini
└── README.md
```

---

## 3. 用 Docker Compose 启动（推荐交付路径）

```bash
cd /workspace
docker compose up --build
```

启动后：

- 演练看板：<http://localhost:8000/>（可在页面上设参数、提交日志、触发断电、看时间线与卷落盘）
- Swagger 文档：<http://localhost:8000/docs>
- 健康检查：`curl http://localhost:8000/healthz`

Compose 会创建命名卷 `ups-shutdown-drill_shared-logs` 并挂载到容器 `/data/shared`，
引擎把日志写到 `/data/shared/drills/<drill_id>/h1.jsonl` 与 `h2.jsonl`。

从宿主机核对共享卷真实文件：

```bash
# 经容器查看
docker compose exec api ls -R /data/shared
docker compose exec api sh -c 'cat /data/shared/drills/<drill_id>/h1.jsonl'

# 或用临时容器直接挂同一个命名卷
docker run --rm -v ups-shutdown-drill_shared-logs:/v alpine ls -R /v
```

一键 API 试跑（在宿主机，需 Python 3，仅用标准库）：

```bash
python3 scripts/api_drill.py all
# 也可单独跑（共 5 个场景）：
python3 scripts/api_drill.py normal            # 正常全链路成功
python3 scripts/api_drill.py lost-contact      # 失联超时 + h2 迟到回执
python3 scripts/api_drill.py storage-timeout  # 存储慢回执超时
python3 scripts/api_drill.py slow-flush        # 【修复回归】慢落盘越限：停发 h1 指令、状态冻结、日志仍落盘
python3 scripts/api_drill.py stall-receipt    # 【修复回归】卡顿越限：查询即失败、存储回执只记迟到
python3 scripts/api_drill.py lost-contact --base http://localhost:8000
```

停止：`docker compose down`（加 `-v` 会删除共享卷）。

---

## 4. 本地无 Docker 直跑（开发/自测方式）

```bash
cd /workspace
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt          # 自测再装：pip install -r requirements-dev.txt

SHARED_VOLUME_DIR=./data/shared \
  uvicorn app.main:app --host 0.0.0.0 --port 8000
```

另开终端：

```bash
python3 scripts/api_drill.py all
python3 -m pytest tests/ -v
```

> 本仓库的实测是在一个**没有 Docker 守护进程、系统 Python 无 pip** 的沙箱中完成的：
> 用 `python3 -m venv --without-pip` + get-pip 引导出 `/tmp/drill-venv`，安装依赖后以
> 与 Dockerfile `CMD` 等价的 `uvicorn app.main:app --host 127.0.0.1 --port 8000` 实跑。
> Compose/YAML 与构建上下文已做静态校验；`docker compose up --build` 本身需在有 Docker 的环境执行（见“余项”）。

---

## 5. API 手册（摘要）

基址 `http://localhost:8000`，所有请求/响应均为 JSON；错误体统一为
`{"error": {"code": "...", "message": "..."}}`。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 健康检查 |
| POST | `/api/drills` | 创建演练，body 为完整配置（可空 `{}` 用默认值） |
| GET | `/api/drills` | 演练列表摘要 |
| GET | `/api/drills/{id}` | 完整状态：阶段、UPS 剩余、两台主机/存储状态、全部事件、未确认设备、迟到回执 |
| PUT | `/api/drills/{id}/config` | 断电前修改参数（断电后 409 `CONFIG_LOCKED`） |
| POST | `/api/drills/{id}/hosts/{h1\|h2}/logs` | 提交日志 `{"message":"...","level":"INFO"}`，仅 ready 受理 |
| POST | `/api/drills/{id}/power-outage` | 触发断电并启动编排（重复触发 409） |
| POST | `/api/drills/{id}/simulate-stall` | 故障注入：body `{"seconds":0.9}`，在事件循环线程同步阻塞 N 秒模拟服务卡顿；响应 `after` 是阻塞结束后的完整状态（可能已懒裁决失败） |
| GET | `/api/drills/{id}/volume/logs` | **从共享卷磁盘回读**该演练的 JSONL 日志（含真实 `persisted_at`） |
| GET | `/api/volume/files` | 共享卷全部文件清单（路径/大小/mtime） |
| GET | `/api/scenarios` | 内置场景与预设参数（`normal`/`lost-contact`/`storage-timeout`/`slow-flush`） |
| POST | `/api/scenarios/{normal\|lost-contact\|storage-timeout\|slow-flush}/run` | 一键创建+提交+断电，返回初始状态 |

`GET /api/drills/{id}` 在原有字段外新增：`terminal`、`finalized_by`（`watchdog`/`status_query`/`list_query`/`host_command_guard:*`/`storage_command_guard`/`host_ack_arrival:*`/`storage_ack_arrival`）、
`cutoff{deadline_wall, deadline_elapsed_seconds, finalized_by, snapshot}`；失败演练的每个设备对象带 `cutoff_phase` 与 `state_basis="cutoff_at_ups_deadline"`；
`late_receipts[]` 每条带 `cutoff_elapsed_seconds`、`late_by_seconds`、`arrival_at_or_after_deadline`。新增事件类型 `shutdown_command_suppressed`（指令被截止守卫停发）。

### curl 走查示例（失联超时）

```bash
B=http://localhost:8000
DID=$(curl -sS -X POST $B/api/drills -H 'Content-Type: application/json' -d '{
  "flush_delay_seconds": 0.25,
  "shutdown_ack_delay_seconds": 0.6,
  "storage_ack_delay_seconds": 0.6,
  "ups_remaining_seconds": 4.0,
  "late_ack_delay_seconds": 1.0,
  "hosts": {"h2": {"unreachable": true}}
}' | jq -r .id)

curl -sS -X POST $B/api/drills/$DID/hosts/h1/logs -H 'Content-Type: application/json' \
  -d '{"message":"h1 收尾日志","level":"INFO"}'
curl -sS -X POST $B/api/drills/$DID/hosts/h2/logs -H 'Content-Type: application/json' \
  -d '{"message":"h2 失联前受理日志","level":"WARN"}'

curl -sS -X POST $B/api/drills/$DID/power-outage
watch -n 0.3 "curl -sS $B/api/drills/$DID | jq -c '{phase, ups:.ups.remaining_seconds, unconfirmed:[.unconfirmed_devices[].device_id], late:[.late_receipts[].device_id]}'"

curl -sS $B/api/drills/$DID/volume/logs | jq .
```

预期：约 4s 后 `phase=failed`、`unconfirmed=["h2","storage"]`、`storage.phase=idle`（指令未下发）；
约 5s 出现 1 条 h2 迟到回执，`phase` 仍为 `failed`。

---

## 6. 自测与实测结果（本次交付前实际执行）

### 6.1 自动化测试：`pytest tests/ -v`

本次修复后在引导出的 `/tmp/drill-venv`（Python 3.11.2 + fastapi 0.165 + pydantic 2.14 + pytest 9 + httpx）中实跑：

```
11 passed in 11.67s
```

| 用例 | 覆盖的规则 |
| --- | --- |
| `test_normal_shutdown_success_and_volume_persistence` | 正常停机全链路成功；事件顺序满足“双确认→存储指令→成功”；3 条日志在卷上 JSONL 真实存在且顺序一致；磁盘文件断言 |
| `test_lost_contact_timeout_lists_h2_and_storage_and_late_ack_ignored` | h2 失联、h1 照常确认；存储指令事件不存在且 `storage=idle`；失败清单恰为 `{h2,storage}`；卷上两台日志都在；终判后 h2 迟到回执被登记且不改判；终态后断电/日志均 409 |
| `test_storage_timeout_only_storage_unconfirmed` | 双主机确认、存储指令已发但回执慢于 UPS；失败清单仅 `{storage}`；存储迟到回执不改判 |
| `test_logs_rejected_immediately_after_outage` | 断电瞬间提交即 409 `LOG_REJECTED_POWER_LOST` |
| `test_config_validation_and_unknown_host` | UPS≤0 / 未知主机覆盖 → 422；未知演练/主机 → 404；断电后改参 → 409 |
| `test_scenario_endpoints_and_health` | `/healthz`、场景列表（含新增 `slow-flush`）、`/api/scenarios/normal/run` 一键成功、未知场景 404 |
| `test_dashboard_served` | `/` 返回看板 HTML（含两个新回归场景按钮与卡顿注入脚本） |
| `test_slow_flush_past_deadline_commands_suppressed_but_logs_persist` **（新）** | 缺陷 A 回归：h1 落盘 1.1s > UPS 0.5s；终判清单 `{h1(draining),storage(idle)}`；h1 关机指令事件数为 0、有 `shutdown_command_suppressed`；h1 阶段经快照冻结为 `draining`；慢日志晚于截止落盘且卷上 JSONL 含真实 `persisted_at` |
| `test_status_query_finalizes_cutoff_even_if_watchdog_cancelled` **（新）** | 取消看门狗任务并越过截止后，`GET` 自身懒裁决 `failed`、`finalized_by=status_query`、清单与截止状态正确；重复查询不产生第二条 `drill_failed` |
| `test_stall_crossing_deadline_storage_receipt_is_late_never_success` **（新）** | 经 `/simulate-stall` 同步阻塞事件循环 0.9s 越过 0.9s 截止：卡顿响应的 `after` 已失败（`status_query`）；存储回执后被登记为迟到（`late_by_seconds>0`、`arrival_at_or_after_deadline=true`）；全程无 `drill_succeeded`，存储保持 `commanded` |
| `test_slow_flush_scenario_preset_runs_through_api` **（新）** | 内置 `slow-flush` 场景一键端到端：失败清单 `{h1,storage}`、suppressed 留痕、h1 冻结 draining、卷记录 2 条 |

测试使用 `httpx.ASGITransport` 直接驱动 FastAPI，每个用例注入 `tmp_path` 下的独立 `VolumeStore`，
后台 asyncio 协程在同一事件循环真实运行（亚秒级时序），不是 mock 时序；卡顿用例在事件循环线程内真实 `time.sleep` 阻塞。

### 6.2 对真实 uvicorn 服务的 API 试跑：`python3 scripts/api_drill.py all`

对最终代码启动的真实 uvicorn（与 Dockerfile `CMD` 等价：`uvicorn app.main:app --host 127.0.0.1 --port 8000`，`SHARED_VOLUME_DIR=/tmp/ups-fix-final/shared`）执行 `all`，**5 个场景全部 `✅ PASS`、进程退出码 0**（脚本对终态、未确认设备集合、各设备截止阶段、指令停发/suppressed、409 拒收、卷记录数、迟到回执时序逐项断言）；服务日志全程无 Traceback / 5xx（149+ 条 200/202/409 请求行）。完整转录存于沙箱 `/tmp/ups-fix-final/api_drill_all.log`。原有三个场景关键时间线（本次复跑数值与基线一致，正常场景判胜仍余 9.99s）：

**normal（配置 flush 0.3s/条、主机回执 0.7s、存储回执 0.7s、UPS 12s，每主机 2 条日志）**

```
t+0.00  power_outage（UPS 剩余 12s）
t+0.25/0.51/0.61  4 条日志逐条 log_persisted → drills/drill-c2b94a0af209/{h1,h2}.jsonl
t+0.61  两台主机下发关机指令
t+1.31  h1、h2 host_confirmed
t+1.31  storage_shutdown_command（闸门满足）
t+2.01  storage_confirmed → drill_succeeded（判胜时 UPS 尚余 9.99s）
断电后补提日志 → HTTP 409 LOG_REJECTED_POWER_LOST
共享卷回读 records=4/4，文件大小与内容正确
```

**lost-contact（h2 unreachable，UPS 4s，late 1.0s）**

```
t+0.51  h1/h2 各自 2 条日志全部落盘；h2 下发指令后 host_unreachable
t+1.10  h1 host_confirmed（另一台照常收尾）
t+4.00  drill_failed：2 台未确认 = 日志主机 h2、共享存储；storage.phase=idle（指令从未下发）
HTTP 409 拒收验证通过
t+5.00  late_ack_ignored：h2 模拟迟到回执登记，verdict_at_receipt=failed，结论不变
共享卷 records=4/4（含失联主机 h2 的日志）
```

**storage-timeout（主机快速，storage ack 2.5s，UPS 1.0s）**

```
t+0.23  h1/h2 confirmed → storage_shutdown_command（storage=commanded）
t+1.00  drill_failed：1 台未确认 = 共享存储（终判来源 watchdog）
t+2.74  storage 迟到回执被登记（晚截止 1.74s），phase 仍 failed、storage 保持 commanded
```

**slow-flush（新增回归，drill-e67c8057fc55；h1 单条落盘 1.8s，UPS 1.2s，h2 快速）**

```
t+0.05  h2 日志落盘 → h2 关机指令 → t+0.15 h2 host_confirmed（两台主机独立收尾，互不阻塞）
t+1.20  drill_failed（watchdog）：未确认 = h1（截止状态 draining）、storage（idle，闸门从未满足）
t+1.80  h1 慢日志 log_persisted → drills/drill-e67c8057fc55/h1.jsonl（真实落盘，卷回读 records=2）
t+1.80  shutdown_command_suppressed（h1）：日志虽已落盘，但截止已到，停发 h1 关机指令
终态 GET：h1.phase=draining（cutoff_phase=draining，快照冻结）；h1 host_shutdown_command 事件数 = 0
脚本 9 项断言全 OK：phase/unconfirmed/双主机阶段/存储 idle/禁发指令/suppressed/409/卷记录数
```

**stall-receipt（新增回归，drill-81a06195abdf；UPS 0.9s，storage ack 0.7s，t+0.25 注入 0.9s 循环卡顿）**

```
t+0.07  h1/h2 confirmed → storage_shutdown_command（storage=commanded，回执定时器约 t+0.78 到期）
t+0.25  客户端 POST /simulate-stall {"seconds":0.9}；服务端事件循环被同步阻塞至约 t+1.15
阻塞结束、端点序列化 after 时：phase=failed、finalized_by=status_query、unconfirmed=[storage]、storage=commanded
        —— 此刻看门狗/回执回调都还没被调度，状态查询已按截止时刻给出失败与截止清单
t+0.90  drill_failed 事件时间戳盖在截止点（预算 0.9s；data.observed_elapsed≈1.15）
t+1.155 排队的 storage 回执回调执行 → late_ack_ignored：late_by=0.255s、arrival_at_or_after_deadline=true
终态：phase 仍 failed、success_events=0、storage.phase=commanded（未被回执改成 confirmed）、卷 records=2
脚本 7 项断言全 OK
```

### 6.3 原生 curl + jq 走查（本次修复后实测）

用 `/tmp/curl_demo.sh`（curl + jq，纯 HTTP）对最终 uvicorn 服务完整走了两个目标用例，转录在 `/tmp/ups-fix-final/curl_walkthrough.log`：

- **慢落盘**（`drill-3ba623777c52`，h1 flush 1.8s / UPS 1.2s）：终态 `phase=failed、finalized_by=watchdog`；清单 `h1=draining(cutoff_state=draining)`、`storage=idle`；慢日志落盘后再查，`h1_command_events=0`、`h1_suppressed_events[0].elapsed=1.80`（该次轮询负载下事件墙钟 2.04s，截止事件仍固定盖 t+1.2）、`h1_phase` 仍为 `draining`；卷回读 `record_count=2`。直接 `cat` 卷文件可见两条 JSONL，慢主机记录 `"persisted_at": "2026-12-06T15:50:12.917+00:00"`（修复前该字段曾为 `null`，已一并修正为先盖时间戳再写卷）。
- **卡顿回执**（`drill-b69834a99457`）：`POST /simulate-stall` 的响应 `after` 直接给出 `after_phase=failed、after_finalized_by=status_query、after_unconfirmed=[storage]、after_storage_phase=commanded`；回执处理后 GET 显示 `success_events=0`、storage 仍 `commanded`，迟到回执 `arrival=1.168 / cutoff=0.9 / late_by=0.268 / after_deadline=true / verdict=failed`。

另外对运行中的服务核对了：`GET /` 返回的看板 HTML 含 `runScenario('slow-flush')` 与 `runStallScenario()` 按钮；`GET /api/scenarios` 含 4 个预设；`GET /api/volume/files` 列出 14 个卷文件。看板内联 JS 已用 `node --check` 通过语法检查。

### 6.4 修复前基线复现（证明两个缺陷真实存在）

在改动前的基线代码上用 `/tmp/repro_baseline.py`（进程内真实 asyncio 协程）复现，两个缺陷均稳定出现：

```
A. slow-flush（h1 落盘 1.6s > UPS 1.0s）
   t+1.00s drill_failed：未确认 ['h1','storage']，终判瞬间 h1.phase=draining
   t+1.604 h1 慢日志落盘后仍出现 host_shutdown_command（失败之后才下发的 h1 指令=1）
   落盘完成后 h1.phase 被改成 shutting_down —— 缺陷 A 复现 ✗
B. stall-race（t+0.25 起同步阻塞循环 0.9s，越过 UPS 0.9s）
   卡顿前 storage.phase=commanded（t+0.075 下发）
   恢复后 t+1.152 storage_confirmed → drill_succeeded（日志甚至写“判胜时 UPS 尚余 0.00s”）
   storage.phase=confirmed、late_receipts=[] —— 缺陷 B 复现 ✗
```

修复后同一脚本重跑：A 的 h1 指令总数=0、阶段保持 `draining`、两条日志仍在卷上；B 变为 `phase=failed`、`drill_failed` 盖在 t+0.9（终判来源 `storage_ack_arrival`）、storage 回执 t+1.151 登记迟到。

### 6.5 交付前核对

- `/tmp/drill-venv/bin/python -m pytest tests/ -q` → **11 passed**（原 7 + 新 4）。
- `python3 scripts/api_drill.py all`（对真实 uvicorn）→ **5/5 PASS，exit 0**；`bash /tmp/curl_demo.sh` → 两个目标用例 JSON 断言全部符合。
- 改动模块 `py_compile` 通过；看板内联脚本 `node --check` 通过；OpenAPI 注册 **11** 个路径（新增 `/api/drills/{id}/simulate-stall`）。
- `docker-compose.yml` 通过 PyYAML 解析（服务 `api`、端口 `8000:8000`、命名卷 `shared-logs:/data/shared`、healthcheck 结构正确）；`Dockerfile` 的 `COPY requirements.txt / app / static` 源路径均存在；`.dockerignore` 排除 tests/scripts/docs 不影响镜像（修复全部位于 `app/`、`static/`，无新增第三方依赖）。
- 本沙箱**没有 docker 二进制/守护进程、无 `/var/run/docker.sock`、非 root 且用户命名空间不可用**（`unshare -U` → Operation not permitted），因此无法在此实际执行 `docker compose up --build`；已用与 Dockerfile `CMD` 完全等价的 venv uvicorn 进程（同环境变量 `SHARED_VOLUME_DIR`、同端口、同卷目录布局）完成全部功能与 API 实测。Compose 启动路径仍需在有 Docker 的环境复验（见第 9 节余项）。

---

## 7. 本次超时判定修复专章（根因 / 改动 / 验证）

### 7.1 题目指出的两个缺陷与根因

1. **慢落盘时“已报失败却仍下发关机指令”**：旧 `_host_sequence` 在逐条落盘结束后**无条件**把主机置为 `shutting_down` 并发 `host_shutdown_command`，既不检查 UPS 截止时刻，也不检查 `drill.terminal`。看门狗在 t=预算 先终判 `failed` 后，慢主机协程在 t>预算 才跑完落盘，于是补发了关机指令；且设备阶段继续被改写，与失败清单里的截止状态不一致。`_command_storage` 同样没有截止守卫。
2. **服务短暂卡顿让迟到存储回执触发成功**：旧 `_ingest_storage_ack`（及主机回执）只判断布尔标志 `drill.terminal`，而终判只由看门狗定时器回调写入。事件循环被卡顿阻塞期间，看门狗与回执的定时器都过期；恢复后若回执回调先于看门狗执行（回执定时器到期更早/同刻按堆序），`terminal` 仍为 False，回执就被当作窗口内确认 → `_finalize_success`。根因是**裁决依赖“某个任务恰好运行过”，而不是依赖从断电起算的截止时刻本身**；此外状态查询路径没有兜底裁决，看门狗任务若被延迟/取消，GET 会一直显示 `outage`。

### 7.2 修复方案：单调截止时刻成为唯一裁决线

- **固定截止点**：`trigger_outage` 时 `deadline_mono = outage_mono + ups_remaining_seconds`（`time.monotonic()`，不受墙钟跳变与卡顿影响）。新增 `deadline_reached(now=None)`（语义为 `now >= deadline`，到期即算）与幂等的 `ensure_cutoff_verdict(drill, by=...)`：未终判且已过截止 → 立即 `_finalize_failure(reason="ups_exhausted", finalized_by=by)`。
- **读路径懒裁决**：`DrillManager.drill_dict`（所有 GET 状态/动作响应的序列化出口）与 `list_summaries` 入口先调用 `ensure_cutoff_verdict(by="status_query"/"list_query")`。因此即使看门狗协程还没运行，`GET /api/drills/{id}` 也返回 `failed` 与截止时未确认设备（回归用例直接取消看门狗任务验证）。
- **回执按到达时刻分流**：`_ingest_host_ack`/`_ingest_storage_ack` 入库前先 `ensure_cutoff_verdict`；只要 `drill.terminal`（含本次守卫刚落判）或到达时刻已过截止，回执只写 `late_receipts` + `late_ack_ignored`，不再修改设备阶段、不 set 确认事件、不触发成功。迟到记录新增 `cutoff_elapsed_seconds / late_by_seconds / arrival_at_or_after_deadline`。
- **指令下发双守卫**：新增 `_issue_host_shutdown_command` 与带布尔返回的 `_command_storage`：下发前检查 `terminal or deadline_reached`，命中则停发、必要时由守卫落判失败，并写 `shutdown_command_suppressed` 事件（含设备 id 与截止预算）。主机落盘协程在终判后仍会把已受理日志写完（真实 JSONL+fsync，卷可查），只是不再发关机指令。
- **截止状态快照**：`_finalize_failure` 终判时把两台主机与存储的 phase/指令/确认时刻冻结进 `drill.cutoff_snapshot`；`drill_dict` 对失败演练用快照覆盖序列化的 `phase` 并附加 `cutoff_phase`、`state_basis`。`unconfirmed_devices[]` 同时带 `state` 与 `cutoff_state`。终判事件的 `elapsed` 固定盖在截止预算点，另在 data 中记录 `finalized_by` 与 `observed_elapsed_seconds`。
- **故障注入与演示资产**：新增 `POST /api/drills/{id}/simulate-stall`（`StallIn.seconds`，在 async 路由内同步 `time.sleep` 阻塞整个事件循环，真实复现卡顿）；`SCENARIO_PRESETS` 与 `api_drill.py` 新增 `slow-flush`、`stall-receipt` 两个场景；看板新增两个一键按钮、卡顿场景 JS 流程、截止状态与迟到晚于秒数展示、suppressed 事件配色。
- **附带修正**：卷上 JSONL 的 `persisted_at` 原来在时间戳盖戳前构造 payload，落盘记录里是 `null`；改为先盖戳再写卷，磁盘记录与 API 内存状态一致。

### 7.3 改动文件

| 文件 | 改动 |
| --- | --- |
| `app/engine.py` | 截止裁决原语与懒裁决；回执/指令守卫；截止快照与序列化覆盖；迟到回执时序字段；suppressed 事件；`finalized_by`；`persisted_at` 时序修正；模块文档更新 |
| `app/schemas.py` | 新增 `StallIn`（卡顿注入参数，0–10s） |
| `app/main.py` | 新增 `/simulate-stall` 路由；新增 `slow-flush` 场景预设；导入 `time`/`StallIn` |
| `static/index.html` | 两个回归场景按钮 + `runStallScenario()`；截止快照/迟到时序展示；suppressed 样式；JS 通过 `node --check` |
| `scripts/api_drill.py` | 场景规格化断言（`expect_host_phases`/`expect_storage_phase`/禁发指令/suppressed/卷记录轮询）；新增 `slow-flush` 与独立 `stall-receipt` 流程；`all` 扩为 5 场景 |
| `scripts/run_api_drill.sh` | 注释更新为 5 场景 |
| `tests/test_timeout_fix.py` | 新增 4 个回归用例（见 6.1 表） |
| `README.md` | 规则映射、状态机/时序、API 手册、实测结果与本专章更新 |

未新增任何第三方依赖；`docker-compose.yml`、`Dockerfile` 无需修改即可包含全部修复（镜像仅 COPY `app/` 与 `static/`）。

### 7.4 复验命令

```bash
# 1) 全量自测（11 用例）
/tmp/drill-venv/bin/python -m pytest tests/ -q

# 2) 启动与容器 CMD 等价的服务（有 Docker 时直接 docker compose up --build）
SHARED_VOLUME_DIR=/tmp/ups-fix-final/shared \
  /tmp/drill-venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8000

# 3) 另开终端：5 场景真实 HTTP 试跑（含两个修复回归）
python3 scripts/api_drill.py all

# 4) 单独复跑两个目标场景
python3 scripts/api_drill.py slow-flush
python3 scripts/api_drill.py stall-receipt
```

本会话实测结果：pytest **11 passed**；API 试跑 **5/5 PASS（exit 0）**；curl+jq 走查两项行为全部符合；基线脚本在改动前稳定复现两个缺陷、改动后均转为正确行为（证据见 6.2/6.3/6.4）。

## 8. 实现内容小结

1. **可运行的 FastAPI 服务**：10 个路由路径（11 个 OpenAPI path 条目，看板 `/` 不入 schema）+ 统一错误码 + OpenAPI + 健康检查 + CORS；模块级 `app` 供 uvicorn/Compose 使用，`create_app(manager=...)` 供测试注入。
2. **确定性的演练引擎**：`Drill/HostState/StorageState/Event/LogRecord` 数据模型 + asyncio 编排协程 + UPS 看门狗 + **单调截止时刻唯一裁决（读路径懒终判、回执/指令守卫、截止快照冻结）**，事件流带墙钟与相对断电秒数。
3. **真实共享卷**：`VolumeStore` 把日志以 JSONL 追加到真实目录并 `fsync`，查询接口从磁盘回读（记录带真实 `persisted_at`）；Compose 用命名卷挂载 `/data/shared`。
4. **三种结局路径 + 两条超时回归**：正常成功、失联超时（列 h2+storage、闸门不开）、存储超时（仅 storage）、慢落盘越限（慢主机+storage、指令停发）、卡顿越限后迟到存储回执（仅 storage、不改判）；所有到期后回执统一进迟到记录。
5. **零依赖看板**：参数表单、两主机日志提交、一键五场景（含慢落盘与卡顿注入）、UPS 倒计时条、设备状态徽章与“截止状态”标注、失败设备清单（含 cutoff_state）、迟到回执区（含晚截止秒数）、增量事件时间线（含 suppressed 高亮）、卷 JSONL 预览，600ms 轮询。
6. **可重复自测资产**：**11 个 pytest 用例**（ASGI 全链路 + 磁盘断言 + 看门狗取消 + 真实循环卡顿）与纯标准库 API 试跑脚本（5 场景，带 PASS/FAIL 断言与退出码，可接 CI）。
7. **容器化交付**：单镜像 `python:3.11-slim`、非 root 用户、healthcheck、Compose 命名卷与端口映射；本次修复无新依赖、无需改 Compose/Dockerfile。

---

## 9. 余项与已知限制

- **本沙箱仍无 Docker 能力**：环境中没有 `docker`/`docker-compose` 二进制、无 `/var/run/docker.sock` 与容器运行时，当前用户 uid=1001 无 root/sudo，且 `unshare -U` 被策略拒绝（无法起 rootless dockerd）。因此本次未能在沙箱内实际执行 `docker compose up --build`；
  已用与 Dockerfile `CMD` 完全等价的 `/tmp/drill-venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8000`（同样设置 `SHARED_VOLUME_DIR`）完成全部 11 个测试与 5 场景真实 HTTP 实测，并通过 PyYAML 解析 Compose、核对 Dockerfile COPY 源路径与 `.dockerignore`。在有 Docker 的机器上 `docker compose up --build` 后执行 `python3 scripts/api_drill.py all` 即可复验；若基础镜像拉取或 PyPI 网络受限，需配置镜像源（本次引导 venv 时使用清华 PyPI 镜像成功）。
- 卡顿注入接口 `POST /api/drills/{id}/simulate-stall` 是**故障注入/教学开关**：它在事件循环线程内同步睡眠，期间该进程的所有请求与后台协程都会暂停；仅限演练环境使用，不应在生产暴露或对真实服务调用。
- 演练状态保存在**单进程内存**（设计为单副本、单 uvicorn worker）；容器/进程重启后演练状态与事件丢失，
  但**共享卷上的 JSONL 日志保留**。若要多副本或历史回溯，可把 `DrillManager` 接到 SQLite/Redis，并让 worker 无状态化。
- 时间采用真实 `asyncio.sleep` 秒级延迟（支持小数，自测用 0.02–1.1s 时序），未做虚拟时钟/单步 tick；
  共享沙箱 CPU 有竞争时秒级定时器可能有几十到两百毫秒调度抖动（实测同一场景重复运行 pytest 耗时 6.8s↔11.7s），所有断言阈值均留有余量，且裁决只看单调截止时刻而非回调先后。超大日志量下按“同主机顺序写”建模，可按需改为并发/批量落盘。
- “主机失联”按演练语义建模为：供电窗口内无关机回执；为验证题目明确要求的“迟到回执不改判”，
  引擎会在终判后按 `late_ack_delay_seconds` 注入一条迟到回执（存储慢回执/卡顿回执则由真实睡眠与阻塞恢复自然产生）。
- 接口无鉴权/多租户，定位为内网演练与教学环境；看板为原生 HTML/JS，无前端构建链（已用 `node --check` 校验脚本语法，未做浏览器自动化点击测试）。
- 未做压测与长时间运行稳定性测试；后台协程在应用关闭时统一 cancel 并 gather。
