# Synoptic Local Pipeline Telemetry 服务介绍说明

## 1. 平台定位与解决的核心痛点

本地运行的爬虫脚本、数据同步任务（ETL Sync）、大模型结构化抽取管线以及批处理脚本，往往以后台进程或定时任务形式静默运行，开发者与运维人员面临四个典型盲区：

1. **过程黑盒**：后台脚本正在抓哪一页、游标停在何处、距离全量数据集完成还差多少，只能靠翻日志文件猜测。
2. **成败模糊**：只知道脚本“还在跑”或“退出了”，看不到实时成功写入量、失败/隔离条数与具体异常现场。
3. **模型与链路不可见**：多个脚本同时调用不同大模型（如 `DeepSeek-V3-0324`、`Qwen2.5-32B-Instruct`、`BGE-M3-Embedding`）或采集引擎（如 `Playwright-Stealth-DOM`、`SQLAlchemy-Cursor-Stream`）时，无法一眼看清哪个模型在承载哪些任务、吞吐速率和延迟表现如何。
4. **暗脚本失控**：部分未接入监控的本地 Python/Node 进程悄悄占用 CPU/内存，或者已注册进程静默崩溃后无人察觉。

**Synoptic Local Pipeline Telemetry Command Center（本地气象流向监控大屏）** 通过极轻量级的注册协议与 `psutil` 主机进程雷达，将上述后台任务统一汇入本地实时指挥大屏。

---

## 2. 系统整体架构与数据流向

系统由 **零依赖接入层（`monitor_sdk.py`）**、**本地采集与持久化服务端（`server.py`）** 与 **科幻气象流向大屏（`web/`）** 三部分组成：

```mermaid
flowchart LR
    A["本地后台脚本<br/>(爬虫 / 同步 / LLM 抽取 / 批处理)"] -->|"方式1: CLI wrap 零代码包装"| SDK["monitor_sdk.py"]
    A -->|"方式2: Python MonitorTask SDK"| SDK
    A -->|"方式3: 跨语言 HTTP REST"| API["FastAPI Telemetry Server<br/>(:8765)"]
    SDK -->|"Fail-open 1.5s 超时 POST"| API
    API --> DB[("SQLite WAL<br/>monitor_state.db")]
    OS["Windows / POSIX<br/>psutil 进程表"] -->|"PID 存活校验与未注册进程发现"| API
    API -->|"1Hz Server-Sent Events (/api/v1/stream)"| UI["Synoptic Command 大屏<br/>(60fps 气象粒子流向画布)"]
```

### 核心设计原则
- **Fail-Open 零阻塞原则**：所有监控上报均使用短超时（推荐 `<= 1.5s`）并捕获网络异常；即便大屏服务重启或未开启，业务爬虫与同步脚本也绝不会报错中断。
- **单机零构建启动**：后端基于 `FastAPI + Uvicorn + SQLite WAL + psutil`，前端采用原生 ES Modules + HiDPI HTML5 Canvas，无需额外前端构建步骤即可在本地离线运行。
- **自动状态看门狗（Watchdog）**：针对实时注册任务（`is_simulated = 0`）：
  - 若任务绑定了 OS `pid` 且该进程已退出但未上报 `/complete`，看门狗会自动将其状态置为 `failed` 并生成 `PROCESS_VANISHED` 异常事件；
  - 若任务超过 `18 秒` 未收到新心跳，自动标记为 `stalled` 提醒排查卡死。

---

## 3. 四层数据血缘拓扑与气象流向映射

大屏主画布将每条任务自动拆解并聚合为 4 个纵向层级（Tier）：

| 层级 | 节点字段 | 含义示例 |
| :--- | :--- | :--- |
| **TIER 01 / SOURCE NODES** | `source_node` | 数据源入口，如 `web.ccgp.gov.cn`、`49.datacenter-policy-v2`、`24.bs-ai-server` |
| **TIER 02 / CRAWL & COLLECT** | `worker_node` | 采集或同步执行器，如 `spider.playwright-01`、`sync.cursor-stream-01` |
| **TIER 03 / MODEL & PARSER** | `model_name` | 推理模型或解析引擎，如 `DeepSeek-V3-0324`、`Qwen2.5-32B-Instruct`、`Playwright-Stealth-DOM` |
| **TIER 04 / TARGET DATASETS** | `target_node` / `dataset_name` | 最终落库数据集，如 `spider-core.craw_bid_info`、`d_policy_enterprise_extract` |

### 气象视觉编码规则（规范见 `DESIGN.md`）
- **流速与粒子密度**：沿三次贝塞尔流线移动的粒子速度与密度，直接由实时 `rps`（`rec/s`）驱动。
- **气象状态色相**：
  - **Synoptic Cyan (`#22B8CF`)**：流线正常高速传输中（`running`）。
  - **Telemetry Emerald (`#2BB673`)**：数据集校验完成（`completed`）及健康状态指标。
  - **Barometric Amber (`#E5A93C`)**：背压限流、WAF 重试或心跳延迟（`retrying` / `stalled`）。
  - **Alert Crimson (`#E05252`)**：任务失败或链路异常湍流（`failed`）。
- **交互血缘隔离**：点击画布中的任意节点，或点击下方任务表中的任意任务行，大屏会自动淡化无关链路，只高亮该节点/任务的完整上下游流向并同步过滤右侧异常事件。

---

## 4. 全屏三翼大屏布局与六大监控视图（SEC-01 ~ SEC-06）

大屏在桌面端采用 `100dvh` 满屏三翼指挥舱布局（左翼 `SEC-02/03`、中央主舞台 `SEC-01/04`、右翼 `SEC-05/06`），无需整页滚动即可一屏俯瞰全盘运行态势：

1. **顶部全景指挥条（Header Vital Strip）**：实时显示宿主机 CPU / RAM **环形 SVG 仪表盘**、活跃/总任务数、全盘实时吞吐（`rec/s` + 近 24 秒实时面积折线图）、累计处理条数、全局成功率与本地时钟；支持按任务类别（`ALL` / `CRAWLER` / `SYNC` / `AI MODEL` / `BATCH`）筛选及一键切换 `DEMO STREAM: ON/OFF`。
2. **`SEC-01` 实时气象流向拓扑 · 数据全链路态势图（中央主视区）**：60fps 110+ 背景大气风丝流场、气压等压线（`1002~1014 hPa`）、扇形雷达扫描与双环信标节点，悬停节点可查看实时速率、异常数与关联任务注释。
3. **`SEC-02` 运行模型与采集引擎路由（左翼上）**：按 `model_name` 聚合展示每个模型/引擎的提供方、活跃管线数、`tok/s`（或 `rec/s`）、平均延迟 `ms`、负载进度条与运行状态。
4. **`SEC-03` 数据集完整度与成败分布（左翼下）**：按 `dataset_name` 聚合展示渐变分段进度条（绿段 `OK`、红段 `ERR`、底槽剩余预期量）、完成百分比与最新游标水位（`CURSOR`）。
5. **`SEC-04` 已注册脚本任务执行明细（中央下舞台）**：结构化任务表，集中呈现任务名称、**用途注释摘要（鼠标悬停任意行弹出完整用途注释浮窗、全链路与启动命令）**、分类标签、状态脉冲点、绑定模型、分段进度、成功/失败数、当前流速/ETA/游标以及关联 OS `PID` 与内存占用。
6. **`SEC-05` 失败任务与异常链路追踪 + `SEC-06` 本地进程雷达（右翼）**：
   - `SEC-05` 展示每条异常或告警的错误类型（如 `HTTP_403_WAF_BLOCK`、`JSON_SCHEMA_MISMATCH`、`PROCESS_VANISHED`）、发生阶段、出错时游标位置、重试次数与堆栈节选。
   - `SEC-06` 通过 `psutil` 扫描本地脚本运行时进程（`python`、`node`、`uvicorn`、`playwright` 等）并渲染 CPU 微条，清晰标出 `TRACKED`（已接入）与 `UNREGISTERED`（未注册暗脚本）。

---

## 5. 运行参数与目录结构

### 环境变量
| 变量名 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `MONITOR_HOST` | `127.0.0.1` | 服务监听地址 |
| `MONITOR_PORT` | `8765` | 服务监听端口 |
| `MONITOR_DB_PATH` | `./monitor_state.db` | SQLite 状态持久化文件路径 |
| `MONITOR_DEMO` | `1` | `1` 启动内置演示数据流；`0` 仅显示真实注册任务 |
| `MONITOR_SERVER_URL` | `http://127.0.0.1:8765` | `monitor_sdk.py` 默认上报目标地址 |

### 关键文件清单
- `server.py` — FastAPI 采集服务端、SQLite 存储、Watchdog 与 SSE 推送
- `monitor_sdk.py` — 零依赖 Python SDK、`wrap` CLI 包装器与 `demo-job` 测试脚本
- `DESIGN.md` / `.stitch/DESIGN.md` — Stitch 语义设计规范
- `web/` — 大屏静态资源（`index.html`、`styles/`、`js/`）
- `docs/AGENT_ONBOARDING.md` — 其他 AI 智能体自动接入协议与代码模板
