/**
 * Zero-dependency Node.js (>=18) / TypeScript SDK for Crawler Flow Monitor.
 * Fail-open design: telemetry timeouts (<= 1.5s) never interrupt business tasks.
 *
 * Quick usage:
 *   import { MonitorTask } from "./crawler_flow.mjs";
 *   const task = new MonitorTask({
 *     taskId: "node-spider-01",
 *     name: "news_api_harvester",
 *     category: "crawler",
 *     sourceNode: "api.news.local",
 *     datasetName: "news_articles",
 *     modelName: "Node-Fetch-JSON",
 *     totalExpected: 1000,
 *     description: "定时抓取行业新闻接口并落库到 news_articles",
 *   });
 *   await task.register();
 *   await task.tick({ processedDelta: 50, successDelta: 49, failedDelta: 1, cursor: "page=2" });
 *   await task.complete("completed", "Finished cleanly");
 */

const DEFAULT_URL = (process.env.MONITOR_SERVER_URL || "http://127.0.0.1:8765").replace(/\/+$/, "");

async function postJson(baseUrl, path, payload, timeoutMs = 1500) {
  try {
    const res = await fetch(`${baseUrl}${path}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(timeoutMs),
    });
    return res.ok;
  } catch {
    return false;
  }
}

export async function reportTask(payload, baseUrl = DEFAULT_URL) {
  return postJson(baseUrl.replace(/\/+$/, ""), "/api/v1/tasks/report", {
    pid: process.pid,
    cwd: process.cwd(),
    cmdline: process.argv.join(" "),
    ...payload,
  });
}

export class MonitorTask {
  constructor(opts = {}) {
    this.baseUrl = (opts.monitorUrl || DEFAULT_URL).replace(/\/+$/, "");
    this.taskId = opts.taskId || `node-${Date.now()}-${Math.random().toString(16).slice(2, 8)}`;
    this.name = opts.name || this.taskId;
    this.category = opts.category || "crawler";
    this.sourceNode = opts.sourceNode || "node.source";
    this.workerNode = opts.workerNode || `worker.${this.name}`;
    this.modelName = opts.modelName || "Node-Runtime";
    this.modelProvider = opts.modelProvider || "nodejs";
    this.datasetName = opts.datasetName || this.name;
    this.targetNode = opts.targetNode || `dataset.${this.datasetName}`;
    this.totalExpected = Number(opts.totalExpected || 0);
    this.description = opts.description || "";
    this.cmdline = opts.cmdline || process.argv.join(" ");
    this.cwd = opts.cwd || process.cwd();
    this.restartCmd = opts.restartCmd || this.cmdline;

    this.processed = 0;
    this.success = 0;
    this.failed = 0;
    this.skipped = 0;
    this.bytesTransferred = 0;
    this.cursor = "init";
    this.stage = "INIT";
    this._lastTs = Date.now();
    this._lastProcessed = 0;
  }

  async register() {
    return postJson(this.baseUrl, "/api/v1/tasks/register", {
      task_id: this.taskId,
      name: this.name,
      category: this.category,
      pid: process.pid,
      cmdline: this.cmdline,
      cwd: this.cwd,
      restart_cmd: this.restartCmd,
      source_node: this.sourceNode,
      worker_node: this.workerNode,
      model_name: this.modelName,
      model_provider: this.modelProvider,
      target_node: this.targetNode,
      dataset_name: this.datasetName,
      total_expected: this.totalExpected,
      description: this.description,
    });
  }

  async tick(delta = {}) {
    const ok = Math.max(0, Number(delta.successDelta || 0));
    const err = Math.max(0, Number(delta.failedDelta || 0));
    const skip = Math.max(0, Number(delta.skippedDelta || 0));
    const proc = delta.processedDelta != null ? Math.max(0, Number(delta.processedDelta)) : ok + err + skip;

    this.processed += proc;
    this.success += ok;
    this.failed += err;
    this.skipped += skip;
    this.bytesTransferred += Math.max(0, Number(delta.bytesDelta || 0));
    if (delta.cursor != null) this.cursor = String(delta.cursor);
    if (delta.stage != null) this.stage = String(delta.stage);

    const now = Date.now();
    const dt = Math.max(0.05, (now - this._lastTs) / 1000);
    const rps = delta.rps != null ? Number(delta.rps) : Number(((this.processed - this._lastProcessed) / dt).toFixed(2));
    this._lastTs = now;
    this._lastProcessed = this.processed;

    return postJson(this.baseUrl, `/api/v1/tasks/${encodeURIComponent(this.taskId)}/heartbeat`, {
      status: delta.status || "running",
      total_expected: delta.totalExpected != null ? Number(delta.totalExpected) : this.totalExpected,
      processed_records: this.processed,
      success_records: this.success,
      failed_records: this.failed,
      skipped_records: this.skipped,
      current_cursor: this.cursor,
      bytes_transferred: this.bytesTransferred,
      rps,
      model_tokens_per_sec: Number(delta.tokensPerSec || 0),
      latency_ms: Number(delta.latencyMs || 0),
      stage: this.stage,
      recent_log: delta.recentLog || `Processed ${this.processed} rows`,
    });
  }

  async reportError(errorType, message, opts = {}) {
    return postJson(this.baseUrl, `/api/v1/tasks/${encodeURIComponent(this.taskId)}/event`, {
      severity: opts.severity || "error",
      error_type: errorType || "NODE_RUNTIME_ERROR",
      stage: opts.stage || this.stage,
      cursor_at_error: String(opts.cursor ?? this.cursor),
      message: String(message).slice(0, 500),
      stack_excerpt: String(opts.stack || "").slice(0, 1500),
      retry_count: Number(opts.retryCount || 0),
    });
  }

  async complete(status = "completed", summary = "") {
    return postJson(this.baseUrl, `/api/v1/tasks/${encodeURIComponent(this.taskId)}/complete`, {
      status,
      processed_records: this.processed,
      success_records: this.success,
      failed_records: this.failed,
      skipped_records: this.skipped,
      current_cursor: this.cursor,
      bytes_transferred: this.bytesTransferred,
      summary: String(summary).slice(0, 300),
    });
  }
}
