"""Zero-dependency local telemetry SDK and CLI wrapper for background scripts.

Usage 1 (CLI Wrapper for any unmodified script):
    python monitor_sdk.py wrap --name "bid_crawler" --category crawler \
        --source "web.ccgp.gov.cn" --dataset "spider-core.craw_bid_info" \
        --model "Playwright-Stealth-DOM" -- python my_spider.py

Usage 2 (Python Context Manager inside your script):
    from monitor_sdk import MonitorTask
    with MonitorTask(
        name="policy_sync",
        category="etl_sync",
        source_node="49.datacenter-policy",
        target_node="target.d_policy_info",
        dataset_name="d_policy_info",
        total_expected=10000,
        model_name="SQLAlchemy-Cursor-Stream",
    ) as task:
        task.tick(processed_delta=100, success_delta=99, failed_delta=1, current_cursor="id=50100")

Usage 3 (Run a standalone test background task with a real OS PID):
    python monitor_sdk.py demo-job
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.request
import uuid
from typing import Any, Optional

DEFAULT_MONITOR_URL = os.environ.get("MONITOR_SERVER_URL", "http://127.0.0.1:8765")
PROGRESS_RE = re.compile(r"\[PROGRESS\]\s*(\d+)\s*/\s*(\d+)(?:\s+cursor=(\S+))?", re.IGNORECASE)
ERROR_HINT_RE = re.compile(r"(Traceback \(most recent call last\)|HTTP\s*429|HTTP\s*403|ReadTimeout|ConnectionError|ERROR|Exception:)", re.IGNORECASE)


class MonitorClient:
    """Fail-safe HTTP client for registering and streaming local script telemetry."""

    def __init__(self, base_url: str = DEFAULT_MONITOR_URL, timeout: float = 1.5) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def _post(self, path: str, payload: dict[str, Any]) -> bool:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            url=f"{self.base_url}{path}",
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return 200 <= resp.status < 300
        except (urllib.error.URLError, TimeoutError, OSError, ValueError):
            # Never crash a monitored crawler/script if the monitor server is offline.
            return False

    def register_task(self, payload: dict[str, Any]) -> bool:
        return self._post("/api/v1/tasks/register", payload)

    def heartbeat(self, task_id: str, payload: dict[str, Any]) -> bool:
        return self._post(f"/api/v1/tasks/{task_id}/heartbeat", payload)

    def report_event(self, task_id: str, payload: dict[str, Any]) -> bool:
        return self._post(f"/api/v1/tasks/{task_id}/event", payload)

    def complete_task(self, task_id: str, payload: dict[str, Any]) -> bool:
        return self._post(f"/api/v1/tasks/{task_id}/complete", payload)


class MonitorTask:
    """Context manager for instrumenting Python crawlers, ETL sync jobs, and model pipelines."""

    def __init__(
        self,
        name: str,
        category: str = "crawler",
        source_node: str = "local.script.input",
        worker_node: Optional[str] = None,
        target_node: Optional[str] = None,
        dataset_name: Optional[str] = None,
        total_expected: int = 0,
        model_name: str = "RuleEngine-Direct",
        model_provider: str = "local-runtime",
        monitor_url: str = DEFAULT_MONITOR_URL,
        task_id: Optional[str] = None,
        cmdline: Optional[str] = None,
        pid: Optional[int] = None,
        description: str = "",
        cwd: Optional[str] = None,
        restart_cmd: Optional[str] = None,
    ) -> None:
        self.client = MonitorClient(base_url=monitor_url)
        self.task_id = task_id or f"task-{uuid.uuid4().hex[:10]}"
        self.name = name
        self.category = category
        self.source_node = source_node
        self.worker_node = worker_node or f"worker.{name}"
        self.dataset_name = dataset_name or name
        self.target_node = target_node or f"dataset.{self.dataset_name}"
        self.total_expected = max(0, int(total_expected))
        self.model_name = model_name
        self.model_provider = model_provider
        self.pid = pid if pid is not None else os.getpid()
        if cmdline:
            self.cmdline = cmdline
        else:
            argv_str = " ".join(sys.argv)
            self.cmdline = f"{sys.executable} {argv_str}" if sys.argv and sys.argv[0].endswith(".py") else argv_str
        self.cwd = cwd or os.getcwd()
        self.restart_cmd = restart_cmd or self.cmdline
        self.description = description[:500]

        self.processed_records = 0
        self.success_records = 0
        self.failed_records = 0
        self.skipped_records = 0
        self.bytes_transferred = 0
        self.current_cursor = "init"
        self.stage = "INIT"
        self.status = "running"
        self.recent_log = "Task initialized"
        self.model_tokens_per_sec = 0.0
        self.latency_ms = 0.0
        self._last_tick_time = time.monotonic()
        self._last_tick_count = 0
        self._lock = threading.Lock()
        self._closed = False

    def __enter__(self) -> "MonitorTask":
        self.register()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        if exc_type is not None:
            stack = "".join(traceback.format_exception(exc_type, exc_val, exc_tb))[-1200:]
            self.report_error(
                error_type=exc_type.__name__,
                message=str(exc_val) or exc_type.__name__,
                stage=self.stage,
                cursor_at_error=self.current_cursor,
                stack_excerpt=stack,
            )
            self.complete(status="failed", summary=f"Unhandled {exc_type.__name__}: {exc_val}")
        elif not self._closed:
            self.complete(status="completed", summary="Completed cleanly")
        return False

    def register(self) -> bool:
        return self.client.register_task(
            {
                "task_id": self.task_id,
                "name": self.name,
                "category": self.category,
                "pid": self.pid,
                "cmdline": self.cmdline,
                "source_node": self.source_node,
                "worker_node": self.worker_node,
                "model_name": self.model_name,
                "model_provider": self.model_provider,
                "target_node": self.target_node,
                "dataset_name": self.dataset_name,
                "total_expected": self.total_expected,
                "description": self.description,
                "cwd": self.cwd,
                "restart_cmd": self.restart_cmd,
            }
        )

    def tick(
        self,
        processed_delta: int = 0,
        success_delta: int = 0,
        failed_delta: int = 0,
        skipped_delta: int = 0,
        bytes_delta: int = 0,
        total_expected: Optional[int] = None,
        current_cursor: Optional[str] = None,
        stage: Optional[str] = None,
        status: Optional[str] = None,
        model_tokens_per_sec: Optional[float] = None,
        latency_ms: Optional[float] = None,
        recent_log: Optional[str] = None,
        rps: Optional[float] = None,
    ) -> bool:
        with self._lock:
            self.processed_records += max(0, int(processed_delta))
            self.success_records += max(0, int(success_delta))
            self.failed_records += max(0, int(failed_delta))
            self.skipped_records += max(0, int(skipped_delta))
            self.bytes_transferred += max(0, int(bytes_delta))
            if total_expected is not None:
                self.total_expected = max(0, int(total_expected))
            if current_cursor is not None:
                self.current_cursor = current_cursor
            if stage is not None:
                self.stage = stage
            if status is not None:
                self.status = status
            if model_tokens_per_sec is not None:
                self.model_tokens_per_sec = float(model_tokens_per_sec)
            if latency_ms is not None:
                self.latency_ms = float(latency_ms)
            if recent_log is not None:
                self.recent_log = recent_log[:300]

            now = time.monotonic()
            dt = max(0.05, now - self._last_tick_time)
            computed_rps = rps
            if computed_rps is None:
                delta_records = max(0, self.processed_records - self._last_tick_count)
                computed_rps = round(delta_records / dt, 2)
            self._last_tick_time = now
            self._last_tick_count = self.processed_records

            payload = {
                "status": self.status,
                "total_expected": self.total_expected,
                "processed_records": self.processed_records,
                "success_records": self.success_records,
                "failed_records": self.failed_records,
                "skipped_records": self.skipped_records,
                "current_cursor": self.current_cursor,
                "bytes_transferred": self.bytes_transferred,
                "rps": computed_rps,
                "model_tokens_per_sec": self.model_tokens_per_sec,
                "latency_ms": self.latency_ms,
                "stage": self.stage,
                "recent_log": self.recent_log,
            }
        return self.client.heartbeat(self.task_id, payload)

    def report_error(
        self,
        error_type: str,
        message: str,
        stage: Optional[str] = None,
        cursor_at_error: Optional[str] = None,
        stack_excerpt: str = "",
        retry_count: int = 0,
        severity: str = "error",
    ) -> bool:
        return self.client.report_event(
            self.task_id,
            {
                "severity": severity,
                "error_type": error_type,
                "stage": stage or self.stage,
                "cursor_at_error": cursor_at_error or self.current_cursor,
                "message": message[:500],
                "stack_excerpt": stack_excerpt[:1500],
                "retry_count": retry_count,
            },
        )

    def complete(self, status: str = "completed", summary: str = "") -> bool:
        self._closed = True
        return self.client.complete_task(
            self.task_id,
            {
                "status": status,
                "processed_records": self.processed_records,
                "success_records": self.success_records,
                "failed_records": self.failed_records,
                "skipped_records": self.skipped_records,
                "current_cursor": self.current_cursor,
                "bytes_transferred": self.bytes_transferred,
                "summary": summary[:300],
            },
        )


def run_wrapped_command(args: argparse.Namespace) -> int:
    """Wrap any external script or command without changing its source code."""
    cmd = list(args.command)
    if cmd and cmd[0] == "--":
        cmd = cmd[1:]
    if not cmd:
        print("Error: no target command provided after --", file=sys.stderr)
        return 2

    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
        encoding="utf-8",
        errors="replace",
    )

    task = MonitorTask(
        name=args.name,
        category=args.category,
        source_node=args.source,
        target_node=f"dataset.{args.dataset}",
        dataset_name=args.dataset,
        total_expected=args.expected,
        model_name=args.model,
        model_provider=args.provider,
        monitor_url=args.url,
        cmdline=" ".join(cmd),
        pid=proc.pid,
        description=args.description,
    )
    task.register()
    stop_event = threading.Event()
    last_lines: list[str] = []

    def _heartbeat_loop() -> None:
        while not stop_event.wait(1.5):
            task.tick(stage="PROCESS_ACTIVE", recent_log=last_lines[-1] if last_lines else "Process running")

    hb_thread = threading.Thread(target=_heartbeat_loop, daemon=True)
    hb_thread.start()

    try:
        assert proc.stdout is not None
        for raw_line in proc.stdout:
            line = raw_line.rstrip("\r\n")
            print(line, flush=True)
            last_lines.append(line)
            if len(last_lines) > 25:
                last_lines.pop(0)

            match = PROGRESS_RE.search(line)
            if match:
                done = int(match.group(1))
                total = int(match.group(2))
                cursor = match.group(3) or f"row={done}"
                delta = max(0, done - task.processed_records)
                task.tick(
                    processed_delta=delta,
                    success_delta=delta,
                    total_expected=total,
                    current_cursor=cursor,
                    stage="STREAMING",
                    recent_log=line,
                )
            elif ERROR_HINT_RE.search(line):
                task.tick(failed_delta=1, status="retrying", stage="ERROR_DETECTED", recent_log=line)
                task.report_error(
                    error_type="STDOUT_ERROR_PATTERN",
                    message=line,
                    stage="SUBPROCESS_EXEC",
                    cursor_at_error=task.current_cursor,
                    stack_excerpt="\n".join(last_lines[-8:]),
                )

        exit_code = proc.wait()
    finally:
        stop_event.set()
        hb_thread.join(timeout=1.0)

    if exit_code == 0:
        task.complete(status="completed", summary=f"Process exited cleanly (code=0)")
    else:
        task.report_error(
            error_type=f"EXIT_CODE_{exit_code}",
            message=f"Wrapped process exited with non-zero code {exit_code}",
            stage="PROCESS_EXIT",
            stack_excerpt="\n".join(last_lines[-12:]),
        )
        task.complete(status="failed", summary=f"Process failed with exit code {exit_code}")
    return exit_code


def run_demo_job(args: argparse.Namespace) -> int:
    """Run a realistic standalone task process so users can observe live PID & progress streaming."""
    total = args.expected or 1200
    with MonitorTask(
        name=args.name or "live_bid_spider_process",
        category=args.category or "crawler",
        source_node=args.source or "web.ccgp.gov.cn",
        target_node=f"dataset.{args.dataset or 'spider-core.craw_bid_info'}",
        dataset_name=args.dataset or "spider-core.craw_bid_info",
        total_expected=total,
        model_name=args.model or "Qwen2.5-32B-Instruct",
        model_provider=args.provider or "vllm-local",
        monitor_url=args.url,
        description=args.description or "独立进程实测任务：模拟抓取政府招投标公告并流式调用 Qwen2.5 模型解析入库。",
    ) as task:
        batch = max(20, total // 18)
        step = 0
        while task.processed_records < total:
            step += 1
            remaining = total - task.processed_records
            current_batch = min(batch, remaining)
            failed = 2 if step in (4, 11) and current_batch >= 10 else 0
            success = current_batch - failed
            cursor = f"page={step}&offset={task.processed_records + current_batch}"

            if failed:
                task.report_error(
                    error_type="HTTP_429_THROTTLE" if step == 4 else "SCHEMA_VALIDATION_WARN",
                    message="Upstream WAF rate limit encountered; switched proxy slot"
                    if step == 4
                    else "Missing publish_date field in 2 extracted nodes; sent to quarantine",
                    stage="DOM_PARSE" if step == 4 else "LLM_EXTRACT",
                    cursor_at_error=cursor,
                    retry_count=1,
                    severity="warning" if step == 4 else "error",
                )

            task.tick(
                processed_delta=current_batch,
                success_delta=success,
                failed_delta=failed,
                bytes_delta=current_batch * 1840,
                current_cursor=cursor,
                stage="LLM_NORMALIZE" if step % 2 == 0 else "PAGE_FETCH",
                status="retrying" if step == 4 else "running",
                model_tokens_per_sec=1420.0 + (step * 37 % 410),
                latency_ms=42.0 + (step * 13 % 35),
                recent_log=f"Batch #{step} synced {success} ok / {failed} quarantined at {cursor}",
            )
            time.sleep(args.interval)
        task.complete(status="completed", summary=f"Finished {total} records with {task.failed_records} quarantined")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Synoptic Local Monitor SDK & CLI Wrapper")
    sub = parser.add_subparsers(dest="subcommand", required=True)

    wrap_p = sub.add_parser("wrap", help="Wrap any existing script command and stream telemetry")
    wrap_p.add_argument("--name", required=True, help="Logical task name")
    wrap_p.add_argument("--category", default="crawler", choices=["crawler", "etl_sync", "llm_extract", "batch_script"])
    wrap_p.add_argument("--source", default="local.source", help="Source node label")
    wrap_p.add_argument("--dataset", default="default_dataset", help="Target dataset/table name")
    wrap_p.add_argument("--model", default="RuleEngine-Direct", help="Model or crawler engine name")
    wrap_p.add_argument("--provider", default="local-runtime", help="Model/engine provider")
    wrap_p.add_argument("--expected", type=int, default=0, help="Expected total record count")
    wrap_p.add_argument("--description", default="", help="Human-readable task purpose annotation")
    wrap_p.add_argument("--url", default=DEFAULT_MONITOR_URL, help="Monitor server URL")
    wrap_p.add_argument("command", nargs=argparse.REMAINDER, help="Command to execute after --")

    demo_p = sub.add_parser("demo-job", help="Run a real standalone Python task process to test live telemetry")
    demo_p.add_argument("--name", default="live_bid_spider_process")
    demo_p.add_argument("--category", default="crawler")
    demo_p.add_argument("--source", default="web.ccgp.gov.cn")
    demo_p.add_argument("--dataset", default="spider-core.craw_bid_info")
    demo_p.add_argument("--model", default="Qwen2.5-32B-Instruct")
    demo_p.add_argument("--provider", default="vllm-local")
    demo_p.add_argument("--expected", type=int, default=1200)
    demo_p.add_argument("--interval", type=float, default=1.0)
    demo_p.add_argument("--description", default="")
    demo_p.add_argument("--url", default=DEFAULT_MONITOR_URL)
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    if args.subcommand == "wrap":
        return run_wrapped_command(args)
    if args.subcommand == "demo-job":
        return run_demo_job(args)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
