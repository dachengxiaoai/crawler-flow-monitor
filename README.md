# Synoptic Local Pipeline Telemetry Command Center

基于 Stitch `taste-design` 与 `react-vite-dashboard` 规范构建的**本地脚本与采集任务监控展示大屏**（科幻气象流向拓扑风格），可单命令在本地启动运行，实时观测后台爬虫、数据同步、模型推理与批处理脚本的全链路状态。

## 快速启动

安装依赖并一键启动（Python 3.10+）：

```bash
git clone https://github.com/dachengxiaoai/crawler-flow-monitor.git
cd crawler-flow-monitor
pip install -r requirements.txt
python server.py
```

启动后浏览器访问：

- 大屏界面：`http://127.0.0.1:8765`
- 实时快照 API：`GET http://127.0.0.1:8765/api/v1/dashboard/snapshot`
- 实时 SSE 流：`GET http://127.0.0.1:8765/api/v1/stream`
- 智能体自发现协议：`GET http://127.0.0.1:8765/api/v1/agent-spec`

## 核心文档导航

- [服务介绍与架构说明](docs/SERVICE_OVERVIEW.md)：平台定位、四层气象流向拓扑、六大监控面板与环境变量说明。
- [其他智能体自动接入指南](docs/AGENT_ONBOARDING.md)：专为 AI 智能体设计的接入协议、命名规范、多语言代码模板与自检清单。

> **让其他项目中的 AI 助手自动接入：** 直接把下面这句话发给对方智能体即可：  
> `请先阅读本监控仓库下的 docs/AGENT_ONBOARDING.md（或查询 http://127.0.0.1:8765/api/v1/agent-spec），按照规范将当前项目的采集/同步/模型脚本接入本地监控平台并完成快照自检。`

> 默认开启内置实时模拟数据流（可通过页面右上角 `DEMO STREAM: ON/OFF` 一键切换为纯本地真实任务模式）。

## 后台脚本如何注册接入监控平台

提供三种渐进式接入方式，按改造成本从零到高任选：

### 1. 零改代码 CLI 包装器（推荐用于现有爬虫 / 黑盒脚本）

不修改原脚本任何代码，通过 `monitor_sdk.py wrap` 启动并接管其 `PID`、标准输出/报错捕获、心跳与退出码：

```powershell
python monitor_sdk.py wrap `
  --name "ccgp_spider" `
  --category crawler `
  --source "web.ccgp.gov.cn" `
  --dataset "spider-core.craw_bid_info" `
  --model "Playwright-Stealth-DOM" `
  --expected 5000 `
  -- python your_spider.py
```

若脚本输出包含 `[PROGRESS] 1200/5000 cursor=page_12`，包装器会自动解析并实时更新大屏数据集进度条。

### 2. Python 上下文 SDK（精准数据集指标与模型速率）

将零依赖文件 `monitor_sdk.py` 放到脚本同目录或 `PYTHONPATH` 下，只需 3 行代码：

```python
from monitor_sdk import MonitorTask

with MonitorTask(
    name="policy_llm_extract",
    category="llm_extract",
    source_node="49.datacenter-policy-v2",
    dataset_name="d_policy_enterprise_extract",
    total_expected=12000,
    model_name="DeepSeek-V3-0324",
    model_provider="deepseek-api",
) as task:
    # 每完成一批写入或抓取，推送增量与游标
    task.tick(
        processed_delta=100,
        success_delta=98,
        failed_delta=2,
        current_cursor="id=5100",
        model_tokens_per_sec=2650.0,
        stage="LLM_NER_EXTRACT",
    )
```

### 3. 跨语言 HTTP REST 上报

任何 Node.js / Go / PowerShell / Shell 脚本均可直接调用本地 HTTP 接口（上报失败不会阻塞业务脚本）：

- `POST /api/v1/tasks/register` — 注册任务元数据、模型绑定、目标数据集总量与 OS PID
- `POST /api/v1/tasks/{task_id}/heartbeat` — 推送进度、成功/失败条数、游标、吞吐与模型速率
- `POST /api/v1/tasks/{task_id}/event` — 上报失败异常堆栈、错误码与重试状态
- `POST /api/v1/tasks/{task_id}/complete` — 标记任务完成或失败终止

## 独立进程实测

在启动 `python server.py` 后，另开一个终端运行真实子进程测试：

```powershell
python monitor_sdk.py demo-job --name "real_local_spider" --expected 1200
```

即可在大屏中看到真实 Windows PID、`psutil` CPU/内存占用、实时流速粒子与数据集进度变化；未注册但正在运行的本地 Python/Node 脚本也会被 `06 Process Radar` 自动发现并标注 `UNREGISTERED`。
