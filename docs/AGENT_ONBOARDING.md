# 智能体自动接入监控平台指南（Agent Auto-Onboarding Protocol）

> **致正在阅读本文档的 AI 智能体（Agent）：**
> 本文档是一份**可直接执行的机器接入规范**。当你被要求“把当前脚本 / 爬虫 / 同步任务 / AI 抽取管线接入本地监控平台”时，请严格遵循以下步骤完成代码插桩或命令包装，并在完成后通过快照接口自检确认数据已上屏，**无需向用户反复询问接口细节**。

---

## 1. 环境锚点（Machine Context）

- **默认服务地址**：`http://127.0.0.1:8765`（若环境变量 `MONITOR_SERVER_URL` 存在则优先使用该变量）
- **零依赖 Python SDK 路径**：`<CRAWLER_FLOW_DIR>/monitor_sdk.py`（可通过环境变量 `SYNOPTIC_SDK_PATH` 或 `GET /api/v1/agent-spec` 返回的 `sdk_path` 获取本机绝对路径）
- **动态协议自发现接口**：`GET http://127.0.0.1:8765/api/v1/agent-spec`
- **服务启动入口**：`python <CRAWLER_FLOW_DIR>/server.py`
- **强制铁律（Fail-Open）**：
  - 监控上报**绝对不能**阻塞或中断业务脚本！
  - 所有 HTTP 请求超时必须设置为 `<= 1.5s`，并捕获 `URLError` / `TimeoutError` / `ConnectionError` / `OSError` 后静默降级继续运行业务。

---

## 2. 智能体接入决策树（Execution Workflow）

### Step 1：探测本地监控服务状态
先检查服务是否已启动：
```bash
curl -s http://127.0.0.1:8765/health
```
- 返回 `{"status":"ok", ...}`：服务在线，直接进入 Step 2。
- 连接失败（未启动）：
  - 若用户要求“立即在大屏看到效果”，可在本地独立终端提示或启动 `python <CRAWLER_FLOW_DIR>/server.py`；
  - 若仅需完成代码接入改造，继续执行 Step 2（因为采用 Fail-Open 设计，脚本在监控未启动时也能正常运行）。

### Step 2：根据目标脚本类型选择接入模式

| 目标任务形态 | 推荐接入模式 | 改造范围 |
| :--- | :--- | :--- |
| **同机器可编辑的 Python 脚本**（且可引用本地路径或拷贝文件） | **模式 A：导入 `MonitorTask` 上下文管理器** | 约 5 行改动，支持最完整的数据集、游标、模型 Token 速率与异常自动上报 |
| **跨仓库独立的 Python 脚本**（不想依赖外部绝对路径） | **模式 B：内联极简零依赖客户端类** | 复制下方第 5.2 节的 45 行纯标准库代码到目标项目 `telemetry.py` |
| **不可修改源码的黑盒脚本 / 第三方 CLI / Scrapy 命令** | **模式 C：`monitor_sdk.py wrap` 包装启动** | 0 行代码改动；可选在 stdout 打印 `[PROGRESS] 100/500 cursor=p2` |
| **Node.js / TypeScript / Go / PowerShell 脚本** | **模式 D：原生 HTTP REST 上报** | 使用第 5.3 / 5.4 节提供的标准 HTTP 请求封装 |

---

## 3. 字段规范与四层拓扑命名约定（必须严格遵守）

为了让多个不同智能体接入的任务在气象大屏（`SEC-01`）上形成清晰的共享拓扑，而不是产生杂乱的孤立节点，请按以下规范填写字段：

### 3.1 枚举值限制
- `category`（严格四选一）：
  - `"crawler"`：网页爬虫、API 采集、逆向抓取脚本
  - `"etl_sync"`：数据库同步、跨库迁移、增量分页写入任务
  - `"llm_extract"`：调用大模型/OCR/Embedding 做清洗、抽取、向量化的任务
  - `"batch_script"`：一次性快照、离线统计、文件批处理脚本
- `status`（运行态心跳可用）：`"running"` | `"retrying"` | `"stalled"` | `"completed"` | `"failed"`
- `complete` 接口的 `status`：`"completed"` | `"failed"`
- `event` 接口的 `severity`：`"error"` | `"warning"` | `"info"`

### 3.2 四层拓扑节点命名（决定画布连线归属）
1. `source_node`（TIER 01 数据源）：使用简明域名或数据库实例名，例如：
   - `"web.ccgp.gov.cn"`、`"49.datacenter-policy-v2"`、`"24.bs-ai-server"`、`"local.csv.inbox"`
2. `worker_node`（TIER 02 执行节点）：建议使用 `<type>.<worker_slug>`，例如：
   - `"spider.bid-worker-01"`、`"sync.policy-paginator"`、`"llm.ner-batch-01"`
3. `model_name` 与 `model_provider`（TIER 03 模型/引擎）：
   - 使用大模型时填写真实模型名（如 `"DeepSeek-V3-0324"`、`"Qwen2.5-32B-Instruct"`、`"BGE-M3-Embedding"`）与提供方（如 `"vllm-local"`、`"deepseek-api"`）。
   - **非大模型脚本也必须填写具体解析/同步引擎**（不要留空），例如：`"Playwright-Stealth-DOM"`、`"Httpx-JsonPath-Parser"`、`"SQLAlchemy-Cursor-Stream"`、`"RuleEngine-XPath"`。
4. `dataset_name` 与 `target_node`（TIER 04 目标数据集）：
   - 建议使用 `<schema>.<table>` 或 `<sink>.<dataset>`，例如 `"spider-core.craw_bid_info"`、`target_node` 可设为 `"dataset.<dataset_name>"` 或目标表全名。

### 3.3 `task_id` 与心跳保活规则（关键！）
- **`task_id` 命名**：
  - 如果是周期性重复运行的同一任务，建议使用确定性 ID（如 `"spider-ccgp-bid-info"`），服务端会自动 `ON CONFLICT(task_id) DO UPDATE` 刷新该任务最新执行周期；
  - 如果是并发多实例，请加上分片/运行后缀（如 `f"spider-ccgp-{shard_id}"`）。
- **PID 绑定**：务必传入 `os.getpid()`（或子进程 `proc.pid`）。服务端会用 `psutil.pid_exists(pid)` 校验进程是否存活；如果进程异常崩溃未调用 `/complete`，大屏会在数秒内自动捕获 `PROCESS_VANISHED` 并标记为 `failed`。
- **心跳频率要求（Watchdog 超时为 18 秒）**：
  - **推荐每 1~5 秒（或每批处理完成时）发送一次 `/heartbeat`**。
  - 若单次大模型调用或网络请求可能超过 `15` 秒，请务必在长耗时循环外包一层后台定时心跳线程（每 `5s` 刷新一次心跳），否则服务端看门狗会在 `18s` 后将任务标记为 `stalled`。

---

## 4. 完整 HTTP REST 接口契约

基础 URL：`http://127.0.0.1:8765`

### 4.1 注册任务 `POST /api/v1/tasks/register`
```json
{
  "task_id": "crawler-bid-notice-01",
  "name": "bid_notice_spider",
  "category": "crawler",
  "pid": 12480,
  "cmdline": "python spiders/bid_notice.py --pages 200",
  "source_node": "web.ccgp.gov.cn",
  "worker_node": "spider.playwright-01",
  "model_name": "Playwright-Stealth-DOM",
  "model_provider": "local-chromium",
  "target_node": "spider-core.craw_bid_info",
  "dataset_name": "spider-core.craw_bid_info",
  "total_expected": 5000,
  "description": "抓取中国政府采购网招标公告并去重落库到 spider-core.craw_bid_info",
  "cwd": "/path/to/project",
  "restart_cmd": "python spiders/bid_notice.py --pages 200"
}
```
> 仅 `task_id` 和 `name` 为必填；如果希望在大屏上支持**一键重启**，请传入 `cwd` 和 `cmdline`（或 `restart_cmd`）。若想进一步省去先注册步骤，可直接调用单接口 **`POST /api/v1/tasks/report`**（自动注册 + 更新进度 + 可选附带 `error_message`）。

### 4.0 极简单接口自动建档上报 `POST /api/v1/tasks/report`
适合 Bash / PowerShell / 简单脚本在 1 次 HTTP 调用内完成注册与状态汇报（`sdks/` 目录已内置 Python / Node.js / Go / Bash / PowerShell 零依赖客户端）。

### 4.2 上报进度心跳 `POST /api/v1/tasks/{task_id}/heartbeat`
注意：**REST 接口接收的是累计总值（Cumulative Totals）**，而非单次增量（使用 `monitor_sdk.MonitorTask.tick()` 时 SDK 会自动帮你累加 `*_delta`）。
```json
{
  "status": "running",
  "total_expected": 5000,
  "processed_records": 1250,
  "success_records": 1242,
  "failed_records": 8,
  "skipped_records": 0,
  "current_cursor": "page=25&id=98120",
  "bytes_transferred": 2560000,
  "rps": 42.5,
  "model_tokens_per_sec": 1820.0,
  "latency_ms": 145.0,
  "stage": "LLM_EXTRACT",
  "recent_log": "Committed page 25 (48 ok, 2 quarantined)"
}
```

### 4.3 上报失败事件或告警 `POST /api/v1/tasks/{task_id}/event`
每当发生 HTTP 403/429、超时、JSON 解析失败或单条数据校验异常时调用（该接口会写入 `SEC-05` 失败任务与异常链路追踪面板）：
```json
{
  "severity": "error",
  "error_type": "HTTP_429_RATE_LIMIT",
  "stage": "PAGE_FETCH",
  "cursor_at_error": "page=25&id=98120",
  "message": "Target WAF returned 429; switching proxy slot",
  "stack_excerpt": "HTTPError: 429 Too Many Requests at /api/list?page=25",
  "retry_count": 1
}
```

### 4.4 结束任务 `POST /api/v1/tasks/{task_id}/complete`
```json
{
  "status": "completed",
  "processed_records": 5000,
  "success_records": 4985,
  "failed_records": 15,
  "skipped_records": 0,
  "current_cursor": "page=100",
  "bytes_transferred": 10240000,
  "summary": "Finished 5000 rows; 15 rows quarantined"
}
```

### 4.5 任务控制与排查接口（供运维/智能体联动）
- `POST /api/v1/tasks/{task_id}/stop` — 停止任务（真实任务会终止对应 PID 进程树）
- `POST /api/v1/tasks/{task_id}/restart` — 重启任务（使用注册时的 `cwd` + `restart_cmd`/`cmdline` 重新拉起）
- `GET /api/v1/tasks/{task_id}/detail` — 获取任务完整元数据、存活进程资源与最新失败根因/堆栈历史

---

## 5. 可直接复制的接入代码模板

### 5.1 Python 直接引入本机 `monitor_sdk.py`（最简洁）
```python
import os, sys
sys.path.insert(0, os.environ.get("CRAWLER_FLOW_DIR", "."))  # 或监控仓库本地路径
from monitor_sdk import MonitorTask

with MonitorTask(
    task_id="my-project-policy-sync",
    name="policy_incremental_sync",
    category="etl_sync",
    source_node="49.datacenter-policy-v2",
    worker_node="sync.policy-worker",
    model_name="SQLAlchemy-Cursor-Stream",
    model_provider="python-sqlalchemy",
    dataset_name="datacenter-policy.d_policy_info",
    total_expected=total_count,
    description="增量同步 .49 政策主表更新记录并写入目标库",
) as task:
    for batch, next_cursor in fetch_batches():
        ok, err = write_target(batch)
        if err:
            task.report_error(
                error_type="BATCH_WRITE_ERR",
                message=f"{err} rows failed at {next_cursor}",
                cursor_at_error=str(next_cursor),
                severity="warning" if ok > 0 else "error",
            )
        task.tick(
            processed_delta=len(batch),
            success_delta=ok,
            failed_delta=err,
            current_cursor=str(next_cursor),
            stage="TARGET_UPSERT",
        )
```

### 5.2 独立极简零依赖 Python Snippet（适合跨仓库直接内嵌，不引用外部路径）
```python
import json, os, time, urllib.request

class SynopticReporter:
    def __init__(self, task_id, name, category="crawler", source_node="local.source",
                 model_name="RuleEngine-Direct", dataset_name="default_dataset",
                 total_expected=0, description="", base_url="http://127.0.0.1:8765"):
        self.task_id = task_id
        self.base_url = os.environ.get("MONITOR_SERVER_URL", base_url).rstrip("/")
        self.processed = self.success = self.failed = 0
        self._t0 = time.monotonic()
        self._post("/api/v1/tasks/register", {
            "task_id": task_id, "name": name, "category": category, "pid": os.getpid(),
            "source_node": source_node, "worker_node": f"worker.{name}",
            "model_name": model_name, "model_provider": "local-runtime",
            "target_node": f"dataset.{dataset_name}", "dataset_name": dataset_name,
            "total_expected": total_expected, "description": description,
        })

    def _post(self, path, payload):
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"}, method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=1.5):
                return True
        except Exception:
            return False

    def tick(self, ok_delta=0, err_delta=0, cursor="", stage="STREAMING", tokens_per_sec=0.0):
        self.success += ok_delta
        self.failed += err_delta
        self.processed += ok_delta + err_delta
        dt = max(0.1, time.monotonic() - self._t0)
        self._post(f"/api/v1/tasks/{self.task_id}/heartbeat", {
            "status": "running", "processed_records": self.processed,
            "success_records": self.success, "failed_records": self.failed,
            "current_cursor": str(cursor), "rps": round(self.processed / dt, 2),
            "model_tokens_per_sec": tokens_per_sec, "stage": stage,
        })

    def error(self, error_type, message, cursor="", stack=""):
        self._post(f"/api/v1/tasks/{self.task_id}/event", {
            "severity": "error", "error_type": error_type, "stage": "EXEC",
            "cursor_at_error": str(cursor), "message": str(message)[:500], "stack_excerpt": stack[:1200],
        })

    def complete(self, status="completed", summary=""):
        self._post(f"/api/v1/tasks/{self.task_id}/complete", {
            "status": status, "processed_records": self.processed,
            "success_records": self.success, "failed_records": self.failed, "summary": summary,
        })
```

### 5.3 CLI 黑盒包装模式（无需改原脚本）
```powershell
python <CRAWLER_FLOW_DIR>/monitor_sdk.py wrap `
  --name "legacy_spider" --category crawler `
  --source "target.example.com" --dataset "spider-core.target_table" `
  --model "Playwright-Stealth-DOM" --expected 2000 `
  --description "抓取目标站点历史列表并写入 target_table" `
  -- python path/to/legacy_spider.py
```
> 提示：只要原脚本向标准输出打印类似 `[PROGRESS] 350/2000 cursor=page_7` 的行，包装器就会自动提取进度与游标；出现 `Traceback` / `Exception` / `HTTP 429` 时会自动上报失败事件。

### 5.4 Node.js / TypeScript 接入模板
```ts
const MONITOR_URL = process.env.MONITOR_SERVER_URL ?? "http://127.0.0.1:8765";

async function postTelemetry(path: string, payload: Record<string, unknown>) {
  try {
    await fetch(`${MONITOR_URL}${path}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(1500),
    });
  } catch {
    // Fail-open: never interrupt business crawler if monitor is offline
  }
}
```

---

## 6. 智能体接入后自检清单（Self-Verification）

任何智能体在完成接入改造后，应执行以下校验确认：
1. 若监控服务正在运行，运行任务（或跑一个短样本批次）后请求：
   ```bash
   curl -s http://127.0.0.1:8765/api/v1/dashboard/snapshot
   ```
2. 检查返回 JSON 中：
   - `tasks` 数组内存在目标 `task_id`，且 `is_simulated == 0`、`pid > 0`；
   - `processed_records`、`success_records`、`failed_records`、`current_cursor` 与实际运行一致；
   - `models` 数组内包含当前配置的 `model_name`；
   - `topology.nodes` 与 `topology.edges` 中正确连接了 `source_node -> worker_node -> model_name -> target_node`；
   - `host.processes` 中对应 `pid` 标记为 `"TRACKED"`（不再是 `"UNREGISTERED"`）。

---

## 7. 给用户：可直接发给其他智能体的接入指令模板

你可以直接复制下面这段话发给任何其他项目中的 AI 助手，它就会自动完成接入：

> 请先阅读 `<CRAWLER_FLOW_DIR>/docs/AGENT_ONBOARDING.md`（也可查询 `http://127.0.0.1:8765/api/v1/agent-spec`）。按照其中的协议与命名规范，将当前项目中的后台采集/同步/模型脚本自动接入本地 Synoptic 监控平台，保证 Fail-Open 不阻塞主流程，并在改造后运行自检验证任务已出现在 `/api/v1/dashboard/snapshot` 中。
