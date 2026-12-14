"""Local Synoptic Telemetry Command Center Backend.

Collects real-time registrations, progress heartbeats, dataset metrics, failure
incidents, model routing telemetry, and local OS process radar data via psutil,
and serves the sci-fi meteorological data flow dashboard + SSE stream.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import shlex
import sqlite3
import subprocess
import threading
import time
from collections import defaultdict
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Optional

import psutil
import uvicorn
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

BASE_DIR = Path(__file__).resolve().parent
WEB_DIR = BASE_DIR / "web"
DB_PATH = Path(os.environ.get("MONITOR_DB_PATH", str(BASE_DIR / "monitor_state.db")))
PORT = int(os.environ.get("MONITOR_PORT", "8765"))
HOST = os.environ.get("MONITOR_HOST", "127.0.0.1")
DEMO_ENABLED_DEFAULT = os.environ.get("MONITOR_DEMO", "1") != "0"

_DB_LOCK = threading.Lock()
_BOOT_TIME = time.time()


def _get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH), check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with _DB_LOCK:
        conn = _get_conn()
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    task_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    category TEXT NOT NULL,
                    status TEXT NOT NULL,
                    pid INTEGER DEFAULT 0,
                    cmdline TEXT DEFAULT '',
                    source_node TEXT NOT NULL,
                    worker_node TEXT NOT NULL,
                    model_name TEXT NOT NULL,
                    model_provider TEXT NOT NULL,
                    target_node TEXT NOT NULL,
                    dataset_name TEXT NOT NULL,
                    total_expected INTEGER DEFAULT 0,
                    processed_records INTEGER DEFAULT 0,
                    success_records INTEGER DEFAULT 0,
                    failed_records INTEGER DEFAULT 0,
                    skipped_records INTEGER DEFAULT 0,
                    current_cursor TEXT DEFAULT '',
                    bytes_transferred INTEGER DEFAULT 0,
                    rps REAL DEFAULT 0.0,
                    model_tokens_per_sec REAL DEFAULT 0.0,
                    latency_ms REAL DEFAULT 0.0,
                    stage TEXT DEFAULT 'INIT',
                    recent_log TEXT DEFAULT '',
                    description TEXT DEFAULT '',
                    cwd TEXT DEFAULT '',
                    restart_cmd TEXT DEFAULT '',
                    last_error_summary TEXT DEFAULT '',
                    is_simulated INTEGER DEFAULT 0,
                    started_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    completed_at REAL DEFAULT NULL
                );
                """
            )
            for alter_col in (
                "description TEXT DEFAULT ''",
                "cwd TEXT DEFAULT ''",
                "restart_cmd TEXT DEFAULT ''",
                "last_error_summary TEXT DEFAULT ''",
            ):
                try:
                    conn.execute(f"ALTER TABLE tasks ADD COLUMN {alter_col};")
                except sqlite3.OperationalError:
                    pass
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT NOT NULL,
                    task_name TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    error_type TEXT NOT NULL,
                    stage TEXT NOT NULL,
                    cursor_at_error TEXT DEFAULT '',
                    message TEXT NOT NULL,
                    stack_excerpt TEXT DEFAULT '',
                    retry_count INTEGER DEFAULT 0,
                    is_simulated INTEGER DEFAULT 0,
                    created_at REAL NOT NULL
                );
                """
            )
            conn.commit()
        finally:
            conn.close()


class TaskRegisterReq(BaseModel):
    task_id: str = Field(..., min_length=1, max_length=120)
    name: str = Field(..., min_length=1, max_length=160)
    category: str = Field(default="crawler")
    pid: int = Field(default=0, ge=0)
    cmdline: str = Field(default="")
    source_node: str = Field(default="local.source")
    worker_node: str = Field(default="worker.local")
    model_name: str = Field(default="RuleEngine-Direct")
    model_provider: str = Field(default="local-runtime")
    target_node: str = Field(default="dataset.default")
    dataset_name: str = Field(default="default_dataset")
    total_expected: int = Field(default=0, ge=0)
    description: str = Field(default="", max_length=500)
    cwd: str = Field(default="", max_length=500)
    restart_cmd: str = Field(default="", max_length=1000)


class TaskReportReq(BaseModel):
    """Single-call zero-config upsert payload for minimal-cost multi-language reporting."""

    task_id: str = Field(..., min_length=1, max_length=120)
    name: Optional[str] = Field(default=None, max_length=160)
    category: str = Field(default="crawler")
    status: str = Field(default="running")
    pid: int = Field(default=0, ge=0)
    cmdline: str = Field(default="")
    cwd: str = Field(default="")
    restart_cmd: str = Field(default="")
    source_node: str = Field(default="local.source")
    worker_node: Optional[str] = None
    model_name: str = Field(default="RuleEngine-Direct")
    model_provider: str = Field(default="local-runtime")
    target_node: Optional[str] = None
    dataset_name: str = Field(default="default_dataset")
    total_expected: Optional[int] = Field(default=None, ge=0)
    processed_records: Optional[int] = Field(default=None, ge=0)
    success_records: Optional[int] = Field(default=None, ge=0)
    failed_records: Optional[int] = Field(default=None, ge=0)
    skipped_records: Optional[int] = Field(default=None, ge=0)
    current_cursor: Optional[str] = None
    bytes_transferred: Optional[int] = Field(default=None, ge=0)
    rps: Optional[float] = Field(default=None, ge=0.0)
    model_tokens_per_sec: Optional[float] = Field(default=None, ge=0.0)
    latency_ms: Optional[float] = Field(default=None, ge=0.0)
    stage: Optional[str] = None
    recent_log: Optional[str] = None
    description: Optional[str] = Field(default=None, max_length=500)
    error_message: Optional[str] = None
    error_type: str = Field(default="RUNTIME_ERROR")
    stack_excerpt: str = Field(default="")


class TaskHeartbeatReq(BaseModel):
    status: Optional[str] = None
    total_expected: Optional[int] = Field(default=None, ge=0)
    processed_records: Optional[int] = Field(default=None, ge=0)
    success_records: Optional[int] = Field(default=None, ge=0)
    failed_records: Optional[int] = Field(default=None, ge=0)
    skipped_records: Optional[int] = Field(default=None, ge=0)
    current_cursor: Optional[str] = None
    bytes_transferred: Optional[int] = Field(default=None, ge=0)
    rps: Optional[float] = Field(default=None, ge=0.0)
    model_tokens_per_sec: Optional[float] = Field(default=None, ge=0.0)
    latency_ms: Optional[float] = Field(default=None, ge=0.0)
    stage: Optional[str] = None
    recent_log: Optional[str] = None
    description: Optional[str] = Field(default=None, max_length=500)


class TaskEventReq(BaseModel):
    severity: str = Field(default="error")
    error_type: str = Field(default="RUNTIME_ERROR")
    stage: str = Field(default="EXEC")
    cursor_at_error: str = Field(default="")
    message: str = Field(..., min_length=1)
    stack_excerpt: str = Field(default="")
    retry_count: int = Field(default=0, ge=0)


class TaskCompleteReq(BaseModel):
    status: str = Field(default="completed")
    processed_records: Optional[int] = None
    success_records: Optional[int] = None
    failed_records: Optional[int] = None
    skipped_records: Optional[int] = None
    current_cursor: Optional[str] = None
    bytes_transferred: Optional[int] = None
    summary: str = Field(default="")


class SynopticDemoSimulator:
    """Seeds and evolves realistic crawler, ETL sync, and LLM extraction streams."""

    BLUEPRINTS = [
        {
            "task_id": "sim-ccgp-bid-spider",
            "name": "ccgp_bid_notice_spider",
            "category": "crawler",
            "source_node": "web.ccgp.gov.cn",
            "worker_node": "spider.playwright-01",
            "model_name": "Playwright-Stealth-DOM",
            "model_provider": "local-chromium",
            "target_node": "spider-core.craw_bid_info",
            "dataset_name": "spider-core.craw_bid_info",
            "total_expected": 18500,
            "base_rps": 48.0,
            "tokens_per_sec": 0.0,
            "latency_ms": 118.0,
            "stages": ["PAGE_FETCH", "DOM_EXTRACT", "DEDUP_WRITE"],
            "description": "抓取中国政府采购网招标与中标公告，基于 Playwright 渲染并去重落库到 spider-core.craw_bid_info。",
        },
        {
            "task_id": "sim-dfcf-research-spider",
            "name": "dfcf_research_report_crawler",
            "category": "crawler",
            "source_node": "eastmoney.report.api",
            "worker_node": "spider.httpx-pool-02",
            "model_name": "Qwen2.5-32B-Instruct",
            "model_provider": "vllm-local-gpu0",
            "target_node": "outer.crawl_dfcf_research_report",
            "dataset_name": "db_enterprise.crawl_dfcf_research_report",
            "total_expected": 6400,
            "base_rps": 22.0,
            "tokens_per_sec": 1840.0,
            "latency_ms": 215.0,
            "stages": ["PDF_DOWNLOAD", "LLM_TABLE_PARSE", "MYSQL_UPSERT"],
            "description": "采集东方财富产业研报接口与 PDF 原文，调用本地 Qwen2.5-32B 抽取核心财务表格与摘要。",
        },
        {
            "task_id": "sim-policy-llm-extract",
            "name": "policy_enterprise_llm_extractor",
            "category": "llm_extract",
            "source_node": "49.datacenter-policy-v2",
            "worker_node": "llm.extract-worker-01",
            "model_name": "DeepSeek-V3-0324",
            "model_provider": "deepseek-api-gateway",
            "target_node": "policy.d_policy_enterprise_extract",
            "dataset_name": "datacenter-policy.d_policy_enterprise_extract",
            "total_expected": 12000,
            "base_rps": 31.0,
            "tokens_per_sec": 3120.0,
            "latency_ms": 340.0,
            "stages": ["CURSOR_SCAN", "LLM_NER_EXTRACT", "SCHEMA_COMMIT"],
            "description": "增量扫描 .49 政策原文表，通过 DeepSeek-V3 结构化抽取企业申报条件与补贴金额字段。",
        },
        {
            "task_id": "sim-achievement-vector-sync",
            "name": "achievement_embedding_sync",
            "category": "etl_sync",
            "source_node": "24.bs-ai-server",
            "worker_node": "sync.cursor-stream-01",
            "model_name": "BGE-M3-Embedding",
            "model_provider": "triton-local-gpu1",
            "target_node": "target.t_achievement_vec",
            "dataset_name": "bs-ai-server.t_achievement",
            "total_expected": 24000,
            "base_rps": 76.0,
            "tokens_per_sec": 4200.0,
            "latency_ms": 64.0,
            "stages": ["KEYSET_PAGINATE", "VECTOR_ENCODE", "BATCH_UPSERT"],
            "description": "从 .24 科技成果库游标分页同步增量记录，生成 BGE-M3 稠密向量并写入检索目标库。",
        },
        {
            "task_id": "sim-enterprise-profile-waf",
            "name": "enterprise_profile_harvester",
            "category": "crawler",
            "source_node": "qichacha.mirror.gateway",
            "worker_node": "spider.proxy-rotator-03",
            "model_name": "AntiBot-OCR-V2",
            "model_provider": "onnx-cpu-cluster",
            "target_node": "outer.crawl_enterprise_profile",
            "dataset_name": "db_enterprise.crawl_enterprise_profile",
            "total_expected": 9200,
            "base_rps": 11.0,
            "tokens_per_sec": 310.0,
            "latency_ms": 480.0,
            "stages": ["PROXY_HANDSHAKE", "CAPTCHA_VERIFY", "RECORD_FLUSH"],
            "description": "通过代理池与 OCR 过检模块抓取工商企业画像变更信息，当前存在 WAF 403 重试与异常隔离。",
        },
        {
            "task_id": "sim-region-alias-snapshot",
            "name": "region_alias_full_snapshot",
            "category": "batch_script",
            "source_node": "153.spider-core",
            "worker_node": "sync.snapshot-batch-01",
            "model_name": "SQLAlchemy-Cursor-Stream",
            "model_provider": "python-sync-engine",
            "target_node": "target.region_alias",
            "dataset_name": "spider-core.region_alias",
            "total_expected": 3420,
            "base_rps": 0.0,
            "tokens_per_sec": 0.0,
            "latency_ms": 18.0,
            "stages": ["FULL_SCAN", "CHECKSUM_VERIFY", "COMPLETED"],
            "description": "对无时间字段的行政区划映射表 region_alias 执行全量只读校验快照同步。",
        },
    ]

    def __init__(self, enabled: bool = True) -> None:
        self.enabled = enabled
        self._tick_count = 0
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._rng = random.Random(42)

    def start(self) -> None:
        self._seed_initial()
        if self._thread is None or not self._thread.is_alive():
            self._stop_event.clear()
            self._thread = threading.Thread(target=self._run_loop, daemon=True)
            self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=1.5)

    def _seed_initial(self) -> None:
        now = time.time()
        with _DB_LOCK:
            conn = _get_conn()
            try:
                for idx, bp in enumerate(self.BLUEPRINTS):
                    existing = conn.execute(
                        "SELECT task_id, description FROM tasks WHERE task_id = ?", (bp["task_id"],)
                    ).fetchone()
                    if existing:
                        if not existing["description"] and bp.get("description"):
                            conn.execute(
                                "UPDATE tasks SET description = ? WHERE task_id = ?",
                                (bp["description"], bp["task_id"]),
                            )
                        continue

                    if bp["task_id"] == "sim-region-alias-snapshot":
                        processed = bp["total_expected"]
                        success = processed
                        failed = 0
                        status = "completed"
                        completed_at = now - 120.0
                        cursor = f"id={processed}"
                        log = "Snapshot verified; 3,420 rows committed with zero drift"
                    elif bp["task_id"] == "sim-enterprise-profile-waf":
                        processed = 3810
                        success = 3642
                        failed = 168
                        status = "retrying"
                        completed_at = None
                        cursor = "ent_id=409182"
                        log = "Proxy node 192.168.10.44 hit HTTP 403 WAF; rotating pool"
                    else:
                        frac = 0.34 + idx * 0.11
                        processed = int(bp["total_expected"] * min(0.82, frac))
                        failed = max(1, int(processed * (0.008 if idx % 2 == 0 else 0.015)))
                        success = processed - failed
                        status = "running"
                        completed_at = None
                        cursor = f"cursor_id={100000 + processed}"
                        log = f"Streaming batch at {bp['base_rps']:.0f} rec/s via {bp['model_name']}"

                    conn.execute(
                        """
                        INSERT INTO tasks (
                            task_id, name, category, status, pid, cmdline,
                            source_node, worker_node, model_name, model_provider,
                            target_node, dataset_name, total_expected, processed_records,
                            success_records, failed_records, skipped_records, current_cursor,
                            bytes_transferred, rps, model_tokens_per_sec, latency_ms,
                            stage, recent_log, description, is_simulated, started_at, updated_at, completed_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
                        """,
                        (
                            bp["task_id"],
                            bp["name"],
                            bp["category"],
                            status,
                            0,
                            f"python workers/{bp['name']}.py --daemon",
                            bp["source_node"],
                            bp["worker_node"],
                            bp["model_name"],
                            bp["model_provider"],
                            bp["target_node"],
                            bp["dataset_name"],
                            bp["total_expected"],
                            processed,
                            success,
                            failed,
                            int(failed * 0.25),
                            cursor,
                            processed * 2048,
                            bp["base_rps"],
                            bp["tokens_per_sec"],
                            bp["latency_ms"],
                            bp["stages"][0],
                            log,
                            bp.get("description", ""),
                            now - (180 + idx * 45),
                            now,
                            completed_at,
                        ),
                    )

                event_count = conn.execute(
                    "SELECT COUNT(*) FROM events WHERE is_simulated = 1"
                ).fetchone()[0]
                if event_count == 0:
                    seed_events = [
                        (
                            "sim-enterprise-profile-waf",
                            "enterprise_profile_harvester",
                            "error",
                            "HTTP_403_WAF_BLOCK",
                            "PROXY_HANDSHAKE",
                            "ent_id=409182",
                            "Target WAF blocked proxy exit IP; 14 requests quarantined for retry",
                            "HTTPError: 403 Forbidden at /api/v2/ent/profile\n  -> proxy_slot=pool-03-node-12",
                            3,
                            now - 24.0,
                        ),
                        (
                            "sim-policy-llm-extract",
                            "policy_enterprise_llm_extractor",
                            "warning",
                            "JSON_SCHEMA_MISMATCH",
                            "LLM_NER_EXTRACT",
                            "policy_id=88421",
                            "DeepSeek-V3 output missing 'subsidy_amount' float; fallback regex applied",
                            "ValidationError: field 'subsidy_amount' expected float, got '面议'",
                            1,
                            now - 52.0,
                        ),
                        (
                            "sim-ccgp-bid-spider",
                            "ccgp_bid_notice_spider",
                            "warning",
                            "HTTP_429_RATE_LIMIT",
                            "PAGE_FETCH",
                            "page=142&bid=99201",
                            "Adaptive backoff triggered for 1.8s after burst rate exceeded threshold",
                            "StatusCode 429 Retry-After=2s on worker spider.playwright-01",
                            2,
                            now - 85.0,
                        ),
                    ]
                    for ev in seed_events:
                        conn.execute(
                            """
                            INSERT INTO events (
                                task_id, task_name, severity, error_type, stage,
                                cursor_at_error, message, stack_excerpt, retry_count,
                                is_simulated, created_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
                            """,
                            ev,
                        )
                conn.commit()
            finally:
                conn.close()

    def _run_loop(self) -> None:
        while not self._stop_event.wait(1.0):
            if not self.enabled:
                continue
            self._tick_count += 1
            now = time.time()
            with _DB_LOCK:
                conn = _get_conn()
                try:
                    for bp in self.BLUEPRINTS:
                        if bp["task_id"] == "sim-region-alias-snapshot":
                            continue
                        row = conn.execute(
                            "SELECT * FROM tasks WHERE task_id = ?", (bp["task_id"],)
                        ).fetchone()
                        if not row or row["status"] == "stopped":
                            continue

                        processed = row["processed_records"]
                        success = row["success_records"]
                        failed = row["failed_records"]
                        total = row["total_expected"]

                        # Wrap around smoothly when a simulated crawler finishes its cycle
                        if processed >= total:
                            processed = int(total * 0.12)
                            success = processed - 2
                            failed = 2

                        jitter = self._rng.uniform(0.75, 1.32)
                        rps = round(bp["base_rps"] * jitter, 1)
                        delta = max(4, int(rps))
                        if processed + delta > total:
                            delta = total - processed

                        fail_delta = 0
                        status = "running"
                        stage = bp["stages"][self._tick_count % len(bp["stages"])]
                        log = f"Processed +{delta} rows at {rps:.1f} rec/s ({stage})"

                        # Periodic realistic failure / retry turbulence
                        if bp["task_id"] == "sim-enterprise-profile-waf":
                            if self._tick_count % 9 in (0, 1, 2):
                                status = "failed" if self._tick_count % 9 == 0 else "retrying"
                                fail_delta = self._rng.randint(1, 3)
                                rps = round(rps * 0.3, 1)
                                log = "WAF challenge spike; routing batch through OCR solver & backoff"
                                if self._tick_count % 9 == 0:
                                    conn.execute(
                                        """
                                        INSERT INTO events (
                                            task_id, task_name, severity, error_type, stage,
                                            cursor_at_error, message, stack_excerpt, retry_count,
                                            is_simulated, created_at
                                        ) VALUES (?, ?, 'error', 'WAF_CAPTCHA_TIMEOUT', ?, ?, ?, ?, ?, 1, ?)
                                        """,
                                        (
                                            bp["task_id"],
                                            bp["name"],
                                            stage,
                                            f"ent_id={409182 + processed}",
                                            f"OCR solver timed out on {fail_delta} challenge frames; queued for retry",
                                            "TimeoutError: AntiBot-OCR-V2 exceeded 450ms SLA on node pool-03",
                                            (self._tick_count // 9) % 5 + 1,
                                            now,
                                        ),
                                    )
                        elif self._tick_count % 14 == 0 and bp["task_id"] == "sim-policy-llm-extract":
                            fail_delta = 1
                            status = "retrying"
                            log = "DeepSeek-V3 JSON repair retry triggered for 1 malformed policy doc"
                            conn.execute(
                                """
                                INSERT INTO events (
                                    task_id, task_name, severity, error_type, stage,
                                    cursor_at_error, message, stack_excerpt, retry_count,
                                    is_simulated, created_at
                                ) VALUES (?, ?, 'warning', 'LLM_JSON_REPAIR', 'LLM_NER_EXTRACT', ?, ?, ?, 1, 1, ?)
                                """,
                                (
                                    bp["task_id"],
                                    bp["name"],
                                    f"policy_id={100000 + processed}",
                                    "Auto-repaired truncated JSON completion from DeepSeek-V3-0324",
                                    "JSONDecodeError: Unterminated string at char 1408 -> repaired",
                                    now,
                                ),
                            )

                        ok_delta = max(0, delta - fail_delta)
                        processed += delta
                        success += ok_delta
                        failed += fail_delta
                        tokens_sec = (
                            round(bp["tokens_per_sec"] * self._rng.uniform(0.85, 1.18), 1)
                            if bp["tokens_per_sec"] > 0
                            else 0.0
                        )
                        latency = round(bp["latency_ms"] * self._rng.uniform(0.82, 1.25), 1)

                        conn.execute(
                            """
                            UPDATE tasks SET
                                status = ?, processed_records = ?, success_records = ?,
                                failed_records = ?, current_cursor = ?,
                                bytes_transferred = bytes_transferred + ?,
                                rps = ?, model_tokens_per_sec = ?, latency_ms = ?,
                                stage = ?, recent_log = ?, updated_at = ?
                            WHERE task_id = ?
                            """,
                            (
                                status,
                                processed,
                                success,
                                failed,
                                f"cursor_id={100000 + processed}",
                                delta * 1920,
                                rps,
                                tokens_sec,
                                latency,
                                stage,
                                log,
                                now,
                                bp["task_id"],
                            ),
                        )

                    # Keep simulated event history bounded
                    conn.execute(
                        """
                        DELETE FROM events WHERE is_simulated = 1 AND id NOT IN (
                            SELECT id FROM events WHERE is_simulated = 1 ORDER BY id DESC LIMIT 40
                        )
                        """
                    )
                    conn.commit()
                finally:
                    conn.close()


simulator = SynopticDemoSimulator(enabled=DEMO_ENABLED_DEFAULT)


_PROC_CACHE: tuple[float, frozenset[int], dict[str, Any]] | None = None


def _inspect_local_processes(registered_pids: dict[int, dict[str, str]]) -> dict[str, Any]:
    """Read live Windows/POSIX host metrics and local script processes via psutil."""
    global _PROC_CACHE
    now = time.time()
    pid_key = frozenset(registered_pids.keys())
    if _PROC_CACHE is not None and (now - _PROC_CACHE[0]) < 2.0 and _PROC_CACHE[1] == pid_key:
        return _PROC_CACHE[2]

    cpu_pct = psutil.cpu_percent(interval=None)
    vm = psutil.virtual_memory()
    net = psutil.net_io_counters()

    script_keywords = ("python", "node", "uvicorn", "scrapy", "playwright", "celery", "pwsh", "powershell")
    processes: list[dict[str, Any]] = []

    for proc in psutil.process_iter(["pid", "name"]):
        try:
            pid = int(proc.info["pid"])
            pname_raw = proc.info.get("name") or "unknown"
            pname = pname_raw.lower()

            is_tracked = pid in registered_pids
            is_script_runtime = any(k in pname for k in script_keywords)
            if not is_tracked and not is_script_runtime:
                continue

            # Fetch detailed attributes only for matching script/tracked processes
            detail = proc.as_dict(attrs=["cmdline", "memory_info", "create_time", "status"])
            cmd_list = detail.get("cmdline") or []
            if not is_tracked and pname in ("conhost.exe", "powershell.exe", "pwsh.exe") and len(cmd_list) <= 1:
                continue

            cmd_str = " ".join(cmd_list) if cmd_list else pname_raw
            mem_mb = round((detail["memory_info"].rss / (1024 * 1024)), 1) if detail.get("memory_info") else 0.0
            proc_cpu = round(proc.cpu_percent(interval=None), 1)
            uptime = max(0, int(now - (detail.get("create_time") or now)))
            tracked_meta = registered_pids.get(pid)

            processes.append(
                {
                    "pid": pid,
                    "name": pname_raw,
                    "cmdline": cmd_str[:160],
                    "cpu_percent": proc_cpu,
                    "memory_mb": mem_mb,
                    "uptime_sec": uptime,
                    "os_status": detail.get("status") or "running",
                    "tracking_state": "TRACKED" if is_tracked else "UNREGISTERED",
                    "task_id": tracked_meta["task_id"] if tracked_meta else None,
                    "task_name": tracked_meta["name"] if tracked_meta else None,
                }
            )
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            continue

    # Prioritize tracked tasks first, then highest memory usage
    processes.sort(key=lambda item: (0 if item["tracking_state"] == "TRACKED" else 1, -item["memory_mb"]))

    result = {
        "cpu_percent": round(cpu_pct, 1),
        "memory_percent": round(vm.percent, 1),
        "memory_used_gb": round(vm.used / (1024**3), 2),
        "memory_total_gb": round(vm.total / (1024**3), 2),
        "net_sent_mb": round(net.bytes_sent / (1024**2), 1),
        "net_recv_mb": round(net.bytes_recv / (1024**2), 1),
        "server_uptime_sec": int(now - _BOOT_TIME),
        "tracked_pid_count": sum(1 for p in processes if p["tracking_state"] == "TRACKED"),
        "unregistered_pid_count": sum(1 for p in processes if p["tracking_state"] == "UNREGISTERED"),
        "processes": processes[:24],
    }
    _PROC_CACHE = (now, pid_key, result)
    return result


def _reconcile_real_tasks(conn: sqlite3.Connection, now: float) -> None:
    """Detect crashed or stalled real local tasks using heartbeat age and psutil PID checks."""
    rows = conn.execute(
        "SELECT task_id, name, pid, status, updated_at, current_cursor, stage FROM tasks "
        "WHERE is_simulated = 0 AND status IN ('running', 'retrying')"
    ).fetchall()
    for row in rows:
        pid = row["pid"]
        age = now - row["updated_at"]
        if pid and pid > 0 and not psutil.pid_exists(pid) and age > 2.0:
            conn.execute(
                "UPDATE tasks SET status = 'failed', rps = 0, recent_log = ?, completed_at = ? WHERE task_id = ?",
                (f"OS Process PID {pid} exited unexpectedly without completion signal", now, row["task_id"]),
            )
            conn.execute(
                """
                INSERT INTO events (
                    task_id, task_name, severity, error_type, stage,
                    cursor_at_error, message, stack_excerpt, retry_count,
                    is_simulated, created_at
                ) VALUES (?, ?, 'error', 'PROCESS_VANISHED', ?, ?, ?, '', 0, 0, ?)
                """,
                (
                    row["task_id"],
                    row["name"],
                    row["stage"],
                    row["current_cursor"],
                    f"Monitored PID {pid} disappeared from OS process table before calling complete()",
                    now,
                ),
            )
        elif age > 18.0:
            conn.execute(
                "UPDATE tasks SET status = 'stalled', rps = 0, recent_log = ? WHERE task_id = ?",
                (f"Heartbeat delayed ({int(age)}s since last tick)", row["task_id"]),
            )


def build_snapshot(category_filter: str = "all") -> dict[str, Any]:
    now = time.time()
    demo_on = simulator.enabled

    with _DB_LOCK:
        conn = _get_conn()
        try:
            _reconcile_real_tasks(conn, now)
            conn.commit()

            where_sim = "" if demo_on else "WHERE is_simulated = 0"
            raw_tasks = [dict(r) for r in conn.execute(f"SELECT * FROM tasks {where_sim} ORDER BY is_simulated ASC, updated_at DESC").fetchall()]
            raw_events = [
                dict(r)
                for r in conn.execute(
                    f"SELECT * FROM events {where_sim} ORDER BY id DESC LIMIT 35"
                ).fetchall()
            ]
        finally:
            conn.close()

    registered_pids: dict[int, dict[str, str]] = {}
    for t in raw_tasks:
        if t["pid"] and t["pid"] > 0 and t["status"] in ("running", "retrying", "stalled"):
            registered_pids[int(t["pid"])] = {"task_id": t["task_id"], "name": t["name"]}

    host_telemetry = _inspect_local_processes(registered_pids)
    pid_lookup = {p["pid"]: p for p in host_telemetry["processes"]}

    filtered_tasks = []
    for t in raw_tasks:
        if category_filter != "all" and t["category"] != category_filter:
            continue
        expected = max(0, int(t["total_expected"] or 0))
        processed = max(0, int(t["processed_records"] or 0))
        success = max(0, int(t["success_records"] or 0))
        failed = max(0, int(t["failed_records"] or 0))
        progress_pct = round(min(100.0, (processed / expected) * 100.0), 1) if expected > 0 else (100.0 if t["status"] == "completed" else 0.0)
        success_rate = round((success / processed) * 100.0, 2) if processed > 0 else 100.0
        eta_sec = int((expected - processed) / t["rps"]) if (expected > processed and t["rps"] > 0.2 and t["status"] in ("running", "retrying")) else None

        proc_info = pid_lookup.get(int(t["pid"])) if t["pid"] else None
        t["progress_pct"] = progress_pct
        t["success_rate"] = success_rate
        t["eta_sec"] = eta_sec
        t["heartbeat_age_sec"] = round(max(0.0, now - t["updated_at"]), 1)
        t["process_cpu"] = proc_info["cpu_percent"] if proc_info else None
        t["process_mem_mb"] = proc_info["memory_mb"] if proc_info else None
        filtered_tasks.append(t)

    # Aggregate Model Telemetry
    model_map: dict[str, dict[str, Any]] = {}
    for t in filtered_tasks:
        mkey = t["model_name"]
        entry = model_map.setdefault(
            mkey,
            {
                "model_name": mkey,
                "provider": t["model_provider"],
                "active_tasks": 0,
                "task_names": [],
                "total_rps": 0.0,
                "tokens_per_sec": 0.0,
                "avg_latency_ms": [],
                "status": "nominal",
            },
        )
        if t["status"] in ("running", "retrying"):
            entry["active_tasks"] += 1
        entry["task_names"].append(t["name"])
        entry["total_rps"] += float(t["rps"] or 0.0)
        entry["tokens_per_sec"] += float(t["model_tokens_per_sec"] or 0.0)
        if t["latency_ms"]:
            entry["avg_latency_ms"].append(float(t["latency_ms"]))
        if t["status"] == "failed":
            entry["status"] = "fault"
        elif t["status"] == "retrying" and entry["status"] != "fault":
            entry["status"] = "degraded"

    models = []
    for m in model_map.values():
        lats = m.pop("avg_latency_ms")
        m["avg_latency_ms"] = round(sum(lats) / len(lats), 1) if lats else 0.0
        m["total_rps"] = round(m["total_rps"], 1)
        m["tokens_per_sec"] = round(m["tokens_per_sec"], 1)
        models.append(m)
    models.sort(key=lambda x: (-x["active_tasks"], -x["total_rps"]))

    # Aggregate Dataset Completeness
    datasets_map: dict[str, dict[str, Any]] = {}
    for t in filtered_tasks:
        dkey = t["dataset_name"]
        d = datasets_map.setdefault(
            dkey,
            {
                "dataset_name": dkey,
                "expected": 0,
                "processed": 0,
                "success": 0,
                "failed": 0,
                "latest_cursor": t["current_cursor"],
                "status": t["status"],
                "rps": 0.0,
            },
        )
        d["expected"] += int(t["total_expected"] or 0)
        d["processed"] += int(t["processed_records"] or 0)
        d["success"] += int(t["success_records"] or 0)
        d["failed"] += int(t["failed_records"] or 0)
        d["rps"] = round(d["rps"] + float(t["rps"] or 0.0), 1)
        if t["status"] in ("failed", "retrying"):
            d["status"] = t["status"]

    datasets = []
    for d in datasets_map.values():
        exp = d["expected"]
        proc = d["processed"]
        d["completeness_pct"] = round(min(100.0, (proc / exp) * 100.0), 1) if exp > 0 else 100.0
        datasets.append(d)

    # Build 4-Stage Topology Nodes & Edges for Synoptic Flow Canvas
    nodes_dict: dict[str, dict[str, Any]] = {}
    edges_dict: dict[tuple[str, str], dict[str, Any]] = {}

    def _touch_node(node_id: str, tier: int, label: str, task: dict[str, Any]) -> None:
        n = nodes_dict.setdefault(
            node_id,
            {
                "id": node_id,
                "tier": tier,
                "label": label,
                "rps": 0.0,
                "errors": 0,
                "status": "nominal",
                "task_ids": [],
                "task_descriptions": [],
            },
        )
        n["rps"] = round(n["rps"] + float(task["rps"] or 0.0), 1)
        n["errors"] += int(task["failed_records"] or 0)
        n["task_ids"].append(task["task_id"])
        desc = (task.get("description") or "").strip()
        if desc:
            n["task_descriptions"].append(f"{task['name']}: {desc}")
        if task["status"] == "failed":
            n["status"] = "failed"
        elif task["status"] in ("retrying", "stalled") and n["status"] != "failed":
            n["status"] = "retrying"

    def _touch_edge(src: str, dst: str, task: dict[str, Any]) -> None:
        e = edges_dict.setdefault(
            (src, dst),
            {
                "source": src,
                "target": dst,
                "rps": 0.0,
                "status": "nominal",
                "task_ids": [],
                "model_name": task["model_name"],
            },
        )
        e["rps"] = round(e["rps"] + float(task["rps"] or 0.0), 1)
        e["task_ids"].append(task["task_id"])
        if task["status"] == "failed":
            e["status"] = "failed"
        elif task["status"] in ("retrying", "stalled") and e["status"] != "failed":
            e["status"] = "retrying"
        elif task["status"] == "completed" and e["rps"] == 0:
            e["status"] = "completed"

    for t in filtered_tasks:
        s_id = f"src::{t['source_node']}"
        w_id = f"wrk::{t['worker_node']}"
        m_id = f"mdl::{t['model_name']}"
        d_id = f"dst::{t['target_node']}"

        _touch_node(s_id, 0, t["source_node"], t)
        _touch_node(w_id, 1, t["worker_node"], t)
        _touch_node(m_id, 2, t["model_name"], t)
        _touch_node(d_id, 3, t["dataset_name"], t)

        _touch_edge(s_id, w_id, t)
        _touch_edge(w_id, m_id, t)
        _touch_edge(m_id, d_id, t)

    total_processed = sum(t["processed_records"] for t in filtered_tasks)
    total_success = sum(t["success_records"] for t in filtered_tasks)
    total_failed = sum(t["failed_records"] for t in filtered_tasks)
    total_rps = round(sum(float(t["rps"] or 0.0) for t in filtered_tasks), 1)
    active_count = sum(1 for t in filtered_tasks if t["status"] in ("running", "retrying"))
    failed_task_count = sum(1 for t in filtered_tasks if t["status"] in ("failed", "stalled", "retrying"))

    summary = {
        "total_tasks": len(filtered_tasks),
        "active_tasks": active_count,
        "attention_tasks": failed_task_count,
        "completed_tasks": sum(1 for t in filtered_tasks if t["status"] == "completed"),
        "total_processed": total_processed,
        "total_success": total_success,
        "total_failed": total_failed,
        "global_success_rate": round((total_success / total_processed) * 100.0, 2) if total_processed > 0 else 100.0,
        "total_rps": total_rps,
        "demo_enabled": demo_on,
        "timestamp": now,
    }

    return {
        "summary": summary,
        "host": host_telemetry,
        "topology": {
            "nodes": list(nodes_dict.values()),
            "edges": list(edges_dict.values()),
        },
        "models": models,
        "datasets": datasets,
        "tasks": filtered_tasks,
        "events": raw_events,
    }


@asynccontextmanager
async def lifespan(_app: FastAPI):
    loop = asyncio.get_running_loop()
    default_handler = loop.get_exception_handler()

    def _ignore_win_reset(cur_loop, context):
        exc = context.get("exception")
        if isinstance(exc, (ConnectionResetError, BrokenPipeError)) or getattr(exc, "winerror", None) == 10054:
            return
        if default_handler is not None:
            default_handler(cur_loop, context)
        else:
            cur_loop.default_exception_handler(context)

    loop.set_exception_handler(_ignore_win_reset)
    init_db()
    # Prime psutil cpu_percent baseline
    psutil.cpu_percent(interval=None)
    simulator.start()
    try:
        yield
    finally:
        simulator.stop()


app = FastAPI(title="Synoptic Local Pipeline Telemetry", lifespan=lifespan)

if WEB_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(WEB_DIR)), name="static")


@app.get("/")
def serve_index():
    return FileResponse(str(WEB_DIR / "index.html"))


@app.get("/health")
def health():
    return {"status": "ok", "demo_enabled": simulator.enabled, "db": str(DB_PATH)}


@app.get("/api/v1/agent-spec")
def agent_spec():
    """Machine-readable onboarding contract for external AI agents and automation scripts."""
    return {
        "service": "Synoptic Local Pipeline Telemetry Command Center",
        "version": "1.0.0",
        "base_url": f"http://{HOST}:{PORT}",
        "sdk_path": str(BASE_DIR / "monitor_sdk.py"),
        "onboarding_doc": str(BASE_DIR / "docs" / "AGENT_ONBOARDING.md"),
        "service_overview_doc": str(BASE_DIR / "docs" / "SERVICE_OVERVIEW.md"),
        "enums": {
            "category": ["crawler", "etl_sync", "llm_extract", "batch_script"],
            "status": ["running", "retrying", "completed", "failed", "stalled", "stopped"],
            "complete_status": ["completed", "failed"],
            "severity": ["error", "warning", "info"],
        },
        "sdks": {
            "python": str(BASE_DIR / "monitor_sdk.py"),
            "java": str(BASE_DIR / "sdks" / "java" / "CrawlerFlowClient.java"),
            "nodejs": str(BASE_DIR / "sdks" / "node" / "crawler_flow.mjs"),
            "go": str(BASE_DIR / "sdks" / "go" / "crawlerflow.go"),
            "bash": str(BASE_DIR / "sdks" / "shell" / "crawler_flow.sh"),
            "powershell": str(BASE_DIR / "sdks" / "shell" / "crawler_flow.ps1"),
        },
        "watchdog": {
            "heartbeat_recommended_interval_sec": 3,
            "stale_timeout_sec": 18,
            "pid_liveness_check": True,
        },
        "endpoints": {
            "health": "GET /health",
            "agent_spec": "GET /api/v1/agent-spec",
            "report": "POST /api/v1/tasks/report (single-call upsert)",
            "register": "POST /api/v1/tasks/register",
            "heartbeat": "POST /api/v1/tasks/{task_id}/heartbeat",
            "event": "POST /api/v1/tasks/{task_id}/event",
            "complete": "POST /api/v1/tasks/{task_id}/complete",
            "stop": "POST /api/v1/tasks/{task_id}/stop",
            "restart": "POST /api/v1/tasks/{task_id}/restart",
            "detail": "GET /api/v1/tasks/{task_id}/detail",
            "snapshot": "GET /api/v1/dashboard/snapshot",
            "stream": "GET /api/v1/stream",
        },
        "schemas": {
            "register": {
                "required": ["task_id", "name"],
                "fields": {
                    "task_id": "string (1..120)",
                    "name": "string (1..160)",
                    "category": "crawler | etl_sync | llm_extract | batch_script",
                    "pid": "integer >= 0 (pass os.getpid() for live psutil tracking)",
                    "cmdline": "string",
                    "source_node": "string (Tier 01 source identifier)",
                    "worker_node": "string (Tier 02 worker/script identifier)",
                    "model_name": "string (Tier 03 model or engine name)",
                    "model_provider": "string",
                    "target_node": "string (Tier 04 target table/sink)",
                    "dataset_name": "string",
                    "total_expected": "integer >= 0",
                    "description": "string (concise task purpose shown on hover tooltip)",
                    "cwd": "string (working directory for UI one-click restart)",
                    "restart_cmd": "string (command to relaunch on UI restart; defaults to cmdline)",
                },
            },
            "heartbeat": {
                "required": [],
                "fields": {
                    "status": "running | retrying | completed | failed | stalled",
                    "total_expected": "integer >= 0",
                    "processed_records": "integer >= 0",
                    "success_records": "integer >= 0",
                    "failed_records": "integer >= 0",
                    "skipped_records": "integer >= 0",
                    "current_cursor": "string",
                    "bytes_transferred": "integer >= 0",
                    "rps": "float >= 0.0",
                    "model_tokens_per_sec": "float >= 0.0",
                    "latency_ms": "float >= 0.0",
                    "stage": "string",
                    "recent_log": "string",
                    "description": "string",
                },
            },
            "event": {
                "required": ["message"],
                "fields": {
                    "severity": "error | warning | info",
                    "error_type": "string",
                    "stage": "string",
                    "cursor_at_error": "string",
                    "message": "string",
                    "stack_excerpt": "string",
                    "retry_count": "integer >= 0",
                },
            },
            "complete": {
                "required": [],
                "fields": {
                    "status": "completed | failed",
                    "processed_records": "integer",
                    "success_records": "integer",
                    "failed_records": "integer",
                    "skipped_records": "integer",
                    "current_cursor": "string",
                    "bytes_transferred": "integer",
                    "summary": "string",
                },
            },
        },
    }


@app.get("/api/v1/dashboard/snapshot")
def get_snapshot(category: str = Query(default="all")):
    return JSONResponse(build_snapshot(category_filter=category))


@app.get("/api/v1/stream")
async def stream_telemetry(request: Request, category: str = Query(default="all")):
    async def event_generator():
        try:
            while True:
                if await request.is_disconnected():
                    break
                payload = json.dumps(build_snapshot(category_filter=category), ensure_ascii=False)
                yield f"data: {payload}\n\n"
                await asyncio.sleep(1.0)
        except (asyncio.CancelledError, ConnectionResetError, BrokenPipeError):
            return

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive"},
    )


@app.post("/api/v1/simulator/toggle")
def toggle_simulator(enabled: Optional[bool] = Query(default=None)):
    simulator.enabled = (not simulator.enabled) if enabled is None else enabled
    return {"demo_enabled": simulator.enabled}


@app.post("/api/v1/tasks/register")
def register_task(req: TaskRegisterReq):
    now = time.time()
    with _DB_LOCK:
        conn = _get_conn()
        try:
            conn.execute(
                """
                INSERT INTO tasks (
                    task_id, name, category, status, pid, cmdline,
                    source_node, worker_node, model_name, model_provider,
                    target_node, dataset_name, total_expected, processed_records,
                    success_records, failed_records, skipped_records, current_cursor,
                    bytes_transferred, rps, model_tokens_per_sec, latency_ms,
                    stage, recent_log, description, cwd, restart_cmd, is_simulated, started_at, updated_at, completed_at
                ) VALUES (?, ?, ?, 'running', ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 0, 0, 'init', 0, 0.0, 0.0, 0.0, 'REGISTERED', 'Registered into synoptic telemetry', ?, ?, ?, 0, ?, ?, NULL)
                ON CONFLICT(task_id) DO UPDATE SET
                    name = excluded.name,
                    category = excluded.category,
                    status = 'running',
                    pid = excluded.pid,
                    cmdline = excluded.cmdline,
                    source_node = excluded.source_node,
                    worker_node = excluded.worker_node,
                    model_name = excluded.model_name,
                    model_provider = excluded.model_provider,
                    target_node = excluded.target_node,
                    dataset_name = excluded.dataset_name,
                    total_expected = excluded.total_expected,
                    description = CASE WHEN excluded.description != '' THEN excluded.description ELSE tasks.description END,
                    cwd = CASE WHEN excluded.cwd != '' THEN excluded.cwd ELSE tasks.cwd END,
                    restart_cmd = CASE WHEN excluded.restart_cmd != '' THEN excluded.restart_cmd ELSE tasks.restart_cmd END,
                    is_simulated = 0,
                    updated_at = excluded.updated_at,
                    completed_at = NULL
                """,
                (
                    req.task_id,
                    req.name,
                    req.category,
                    req.pid,
                    req.cmdline,
                    req.source_node,
                    req.worker_node,
                    req.model_name,
                    req.model_provider,
                    req.target_node,
                    req.dataset_name,
                    req.total_expected,
                    req.description,
                    req.cwd,
                    req.restart_cmd,
                    now,
                    now,
                ),
            )
            conn.commit()
        finally:
            conn.close()
    return {"status": "registered", "task_id": req.task_id}


@app.post("/api/v1/tasks/{task_id}/heartbeat")
def heartbeat_task(task_id: str, req: TaskHeartbeatReq):
    now = time.time()
    with _DB_LOCK:
        conn = _get_conn()
        try:
            row = conn.execute("SELECT task_id FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail=f"Task {task_id} not registered")

            fields: list[str] = ["updated_at = ?"]
            values: list[Any] = [now]
            for col in (
                "status",
                "total_expected",
                "processed_records",
                "success_records",
                "failed_records",
                "skipped_records",
                "current_cursor",
                "bytes_transferred",
                "rps",
                "model_tokens_per_sec",
                "latency_ms",
                "stage",
                "recent_log",
                "description",
            ):
                val = getattr(req, col)
                if val is not None:
                    fields.append(f"{col} = ?")
                    values.append(val)

            values.append(task_id)
            conn.execute(f"UPDATE tasks SET {', '.join(fields)} WHERE task_id = ?", values)
            conn.commit()
        finally:
            conn.close()
    return {"status": "ok", "task_id": task_id}


@app.post("/api/v1/tasks/{task_id}/event")
def report_event(task_id: str, req: TaskEventReq):
    now = time.time()
    with _DB_LOCK:
        conn = _get_conn()
        try:
            row = conn.execute("SELECT name FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            task_name = row["name"] if row else task_id
            conn.execute(
                """
                INSERT INTO events (
                    task_id, task_name, severity, error_type, stage,
                    cursor_at_error, message, stack_excerpt, retry_count,
                    is_simulated, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
                """,
                (
                    task_id,
                    task_name,
                    req.severity,
                    req.error_type,
                    req.stage,
                    req.cursor_at_error,
                    req.message,
                    req.stack_excerpt,
                    req.retry_count,
                    now,
                ),
            )
            if req.severity in ("error", "warning") and row:
                summary_line = f"[{req.error_type}] {req.message}"[:300]
                conn.execute(
                    "UPDATE tasks SET last_error_summary = ? WHERE task_id = ?",
                    (summary_line, task_id),
                )
            conn.commit()
        finally:
            conn.close()
    return {"status": "recorded", "task_id": task_id}


@app.post("/api/v1/tasks/{task_id}/complete")
def complete_task(task_id: str, req: TaskCompleteReq):
    now = time.time()
    final_status = req.status if req.status in ("completed", "failed") else "completed"
    with _DB_LOCK:
        conn = _get_conn()
        try:
            row = conn.execute("SELECT task_id FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail=f"Task {task_id} not registered")

            fields = [
                "status = ?",
                "rps = ?",
                "stage = ?",
                "updated_at = ?",
                "completed_at = ?",
            ]
            values: list[Any] = [final_status, 0.0, "COMPLETED" if final_status == "completed" else "TERMINATED", now, now]
            for col in (
                "processed_records",
                "success_records",
                "failed_records",
                "skipped_records",
                "current_cursor",
                "bytes_transferred",
            ):
                val = getattr(req, col)
                if val is not None:
                    fields.append(f"{col} = ?")
                    values.append(val)
            if req.summary:
                fields.append("recent_log = ?")
                values.append(req.summary)
            values.append(task_id)
            conn.execute(f"UPDATE tasks SET {', '.join(fields)} WHERE task_id = ?", values)
            conn.commit()
        finally:
            conn.close()
    return {"status": final_status, "task_id": task_id}


@app.post("/api/v1/tasks/report")
def report_task_upsert(req: TaskReportReq):
    """Single-call zero-config endpoint: auto-registers if unknown and applies latest progress."""
    now = time.time()
    display_name = req.name or req.task_id
    worker = req.worker_node or f"worker.{display_name}"
    target = req.target_node or f"dataset.{req.dataset_name}"
    with _DB_LOCK:
        conn = _get_conn()
        try:
            existing = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (req.task_id,)).fetchone()
            if not existing:
                conn.execute(
                    """
                    INSERT INTO tasks (
                        task_id, name, category, status, pid, cmdline,
                        source_node, worker_node, model_name, model_provider,
                        target_node, dataset_name, total_expected, processed_records,
                        success_records, failed_records, skipped_records, current_cursor,
                        bytes_transferred, rps, model_tokens_per_sec, latency_ms,
                        stage, recent_log, description, cwd, restart_cmd, last_error_summary,
                        is_simulated, started_at, updated_at, completed_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', 0, ?, ?, ?)
                    """,
                    (
                        req.task_id,
                        display_name,
                        req.category,
                        req.status,
                        req.pid,
                        req.cmdline,
                        req.source_node,
                        worker,
                        req.model_name,
                        req.model_provider,
                        target,
                        req.dataset_name,
                        req.total_expected or 0,
                        req.processed_records or 0,
                        req.success_records or 0,
                        req.failed_records or 0,
                        req.skipped_records or 0,
                        req.current_cursor or "init",
                        req.bytes_transferred or 0,
                        req.rps or 0.0,
                        req.model_tokens_per_sec or 0.0,
                        req.latency_ms or 0.0,
                        req.stage or "STREAMING",
                        req.recent_log or "Auto-registered via /tasks/report",
                        req.description or "",
                        req.cwd,
                        req.restart_cmd,
                        now,
                        now,
                        now if req.status in ("completed", "failed") else None,
                    ),
                )
            else:
                fields: list[str] = ["updated_at = ?", "status = ?", "is_simulated = 0"]
                values: list[Any] = [now, req.status]
                if req.status in ("completed", "failed"):
                    fields.append("completed_at = ?")
                    values.append(now)
                else:
                    fields.append("completed_at = NULL")
                optional_map = {
                    "name": req.name,
                    "category": req.category if req.name else None,
                    "pid": req.pid if req.pid > 0 else None,
                    "cmdline": req.cmdline or None,
                    "cwd": req.cwd or None,
                    "restart_cmd": req.restart_cmd or None,
                    "total_expected": req.total_expected,
                    "processed_records": req.processed_records,
                    "success_records": req.success_records,
                    "failed_records": req.failed_records,
                    "skipped_records": req.skipped_records,
                    "current_cursor": req.current_cursor,
                    "bytes_transferred": req.bytes_transferred,
                    "rps": req.rps,
                    "model_tokens_per_sec": req.model_tokens_per_sec,
                    "latency_ms": req.latency_ms,
                    "stage": req.stage,
                    "recent_log": req.recent_log,
                    "description": req.description,
                }
                for col, val in optional_map.items():
                    if val is not None:
                        fields.append(f"{col} = ?")
                        values.append(val)
                values.append(req.task_id)
                conn.execute(f"UPDATE tasks SET {', '.join(fields)} WHERE task_id = ?", values)

            if req.error_message:
                summary_line = f"[{req.error_type}] {req.error_message}"[:300]
                conn.execute(
                    """
                    INSERT INTO events (
                        task_id, task_name, severity, error_type, stage,
                        cursor_at_error, message, stack_excerpt, retry_count,
                        is_simulated, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?)
                    """,
                    (
                        req.task_id,
                        display_name,
                        "error" if req.status == "failed" else "warning",
                        req.error_type,
                        req.stage or "EXEC",
                        req.current_cursor or "",
                        req.error_message[:500],
                        req.stack_excerpt[:1500],
                        now,
                    ),
                )
                conn.execute(
                    "UPDATE tasks SET last_error_summary = ? WHERE task_id = ?",
                    (summary_line, req.task_id),
                )
            conn.commit()
        finally:
            conn.close()
    return {"status": "ok", "task_id": req.task_id}


def _terminate_pid_tree(pid: int) -> bool:
    """Gracefully terminate a process and its children via psutil."""
    if not pid or pid <= 0 or not psutil.pid_exists(pid):
        return False
    try:
        parent = psutil.Process(pid)
        procs = parent.children(recursive=True) + [parent]
        for p in procs:
            try:
                p.terminate()
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
        _, alive = psutil.wait_procs(procs, timeout=2.0)
        for p in alive:
            try:
                p.kill()
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
        return True
    except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
        return False


@app.post("/api/v1/tasks/{task_id}/stop")
def stop_task(task_id: str):
    """Stop a running task (terminates local OS PID tree for real tasks, pauses simulated tasks)."""
    now = time.time()
    with _DB_LOCK:
        conn = _get_conn()
        try:
            row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail=f"Task {task_id} not found")
            pid = int(row["pid"] or 0)
            is_sim = int(row["is_simulated"] or 0)
        finally:
            conn.close()

    terminated = False
    if not is_sim and pid > 0:
        terminated = _terminate_pid_tree(pid)

    with _DB_LOCK:
        conn = _get_conn()
        try:
            conn.execute(
                """
                UPDATE tasks SET
                    status = 'stopped', rps = 0.0, stage = 'STOPPED_BY_USER',
                    recent_log = ?, updated_at = ?, completed_at = ?
                WHERE task_id = ?
                """,
                (
                    f"由控制台手动停止 (PID {pid} 已终止)" if terminated else "由控制台手动停止任务",
                    now,
                    now,
                    task_id,
                ),
            )
            conn.execute(
                """
                INSERT INTO events (
                    task_id, task_name, severity, error_type, stage,
                    cursor_at_error, message, stack_excerpt, retry_count,
                    is_simulated, created_at
                ) VALUES (?, ?, 'info', 'TASK_STOPPED_BY_USER', 'CONTROL', ?, ?, '', 0, ?, ?)
                """,
                (
                    task_id,
                    row["name"],
                    row["current_cursor"] or "",
                    f"控制台手动停止任务（PID={pid}, terminated={terminated}）",
                    is_sim,
                    now,
                ),
            )
            conn.commit()
        finally:
            conn.close()
    return {"status": "stopped", "task_id": task_id, "pid": pid, "terminated": terminated}


@app.post("/api/v1/tasks/{task_id}/restart")
def restart_task(task_id: str):
    """Restart a task: resumes simulated tasks or relaunches local OS process via restart_cmd/cmdline."""
    now = time.time()
    with _DB_LOCK:
        conn = _get_conn()
        try:
            row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail=f"Task {task_id} not found")
            task = dict(row)
        finally:
            conn.close()

    is_sim = int(task.get("is_simulated") or 0)
    if is_sim:
        with _DB_LOCK:
            conn = _get_conn()
            try:
                conn.execute(
                    """
                    UPDATE tasks SET
                        status = 'running', stage = 'RESTARTED',
                        recent_log = '控制台已重新激活演示数据流', updated_at = ?, completed_at = NULL
                    WHERE task_id = ?
                    """,
                    (now, task_id),
                )
                conn.execute(
                    """
                    INSERT INTO events (
                        task_id, task_name, severity, error_type, stage,
                        cursor_at_error, message, stack_excerpt, retry_count,
                        is_simulated, created_at
                    ) VALUES (?, ?, 'info', 'TASK_RESTARTED_BY_USER', 'CONTROL', ?, ?, '', 0, 1, ?)
                    """,
                    (task_id, task["name"], task.get("current_cursor") or "", "控制台重启模拟流任务", now),
                )
                conn.commit()
            finally:
                conn.close()
        return {"status": "running", "task_id": task_id, "pid": 0, "restarted": True}

    launch_cmd = (task.get("restart_cmd") or task.get("cmdline") or "").strip()
    if not launch_cmd:
        raise HTTPException(
            status_code=400,
            detail="该任务注册时未提供 cmdline 或 restart_cmd，无法由控制台直接拉起新进程。",
        )

    old_pid = int(task.get("pid") or 0)
    if old_pid > 0:
        _terminate_pid_tree(old_pid)

    work_dir = (task.get("cwd") or "").strip()
    if not work_dir or not Path(work_dir).exists():
        work_dir = str(BASE_DIR)

    popen_kwargs: dict[str, Any] = {
        "cwd": work_dir,
        "stdout": subprocess.DEVNULL,
        "stderr": subprocess.DEVNULL,
        "shell": True,
    }
    if os.name == "nt":
        popen_kwargs["creationflags"] = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) | getattr(subprocess, "DETACHED_PROCESS", 0)
    else:
        popen_kwargs["start_new_session"] = True

    try:
        proc = subprocess.Popen(launch_cmd, **popen_kwargs)
    except OSError as exc:
        raise HTTPException(status_code=500, detail=f"拉起进程失败: {exc}") from exc

    with _DB_LOCK:
        conn = _get_conn()
        try:
            conn.execute(
                """
                UPDATE tasks SET
                    status = 'running', pid = ?, stage = 'RESTARTED',
                    recent_log = ?, updated_at = ?, completed_at = NULL
                WHERE task_id = ?
                """,
                (proc.pid, f"控制台已重启进程 (新 PID {proc.pid})", now, task_id),
            )
            conn.execute(
                """
                INSERT INTO events (
                    task_id, task_name, severity, error_type, stage,
                    cursor_at_error, message, stack_excerpt, retry_count,
                    is_simulated, created_at
                ) VALUES (?, ?, 'info', 'TASK_RESTARTED_BY_USER', 'CONTROL', ?, ?, ?, 0, 0, ?)
                """,
                (
                    task_id,
                    task["name"],
                    task.get("current_cursor") or "",
                    f"控制台重启任务: old_pid={old_pid} -> new_pid={proc.pid}",
                    f"cwd={work_dir}\ncmd={launch_cmd}",
                    now,
                ),
            )
            conn.commit()
        finally:
            conn.close()
    return {"status": "running", "task_id": task_id, "pid": proc.pid, "restarted": True}


@app.get("/api/v1/tasks/{task_id}/detail")
def get_task_detail(task_id: str):
    """Return full metadata, live psutil process stats, and failure root-cause history for a task."""
    with _DB_LOCK:
        conn = _get_conn()
        try:
            row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail=f"Task {task_id} not found")
            task = dict(row)
            events = [
                dict(e)
                for e in conn.execute(
                    "SELECT * FROM events WHERE task_id = ? ORDER BY id DESC LIMIT 50", (task_id,)
                ).fetchall()
            ]
        finally:
            conn.close()

    pid = int(task.get("pid") or 0)
    live_process = None
    if pid > 0 and psutil.pid_exists(pid):
        try:
            p = psutil.Process(pid)
            live_process = {
                "pid": pid,
                "name": p.name(),
                "status": p.status(),
                "cpu_percent": round(p.cpu_percent(interval=None), 1),
                "memory_mb": round(p.memory_info().rss / (1024 * 1024), 1),
                "num_threads": p.num_threads(),
                "cmdline": " ".join(p.cmdline())[:240],
            }
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            live_process = None

    latest_error = next((e for e in events if e["severity"] in ("error", "warning")), None)
    return {
        "task": task,
        "live_process": live_process,
        "latest_error": latest_error,
        "events": events,
    }


def main() -> None:
    print(f"[SYNOPTIC MONITOR] Starting command center on http://{HOST}:{PORT}")
    uvicorn.run(app, host=HOST, port=PORT, log_level="warning")


if __name__ == "__main__":
    main()
