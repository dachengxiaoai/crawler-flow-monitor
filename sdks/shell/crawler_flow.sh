#!/usr/bin/env bash
# Zero-dependency Bash helper for Crawler Flow Monitor (uses curl, fail-open).
# Usage:
#   source crawler_flow.sh
#   cf_report "bash-backup-01" "daily_dump" 120 120 0 1000 "batch_script" "同步全量备份到归档目录"

MONITOR_SERVER_URL="${MONITOR_SERVER_URL:-http://127.0.0.1:8765}"

cf_report() {
  local task_id="$1"
  local name="$2"
  local processed="${3:-0}"
  local success="${4:-0}"
  local failed="${5:-0}"
  local expected="${6:-0}"
  local category="${7:-batch_script}"
  local description="${8:-}"
  local status="${9:-running}"

  curl -sS -m 1.5 -X POST "${MONITOR_SERVER_URL}/api/v1/tasks/report" \
    -H "Content-Type: application/json" \
    -d "{\"task_id\":\"${task_id}\",\"name\":\"${name}\",\"category\":\"${category}\",\"status\":\"${status}\",\"pid\":$$,\"processed_records\":${processed},\"success_records\":${success},\"failed_records\":${failed},\"total_expected\":${expected},\"description\":\"${description}\"}" \
    >/dev/null 2>&1 || true
}

cf_error() {
  local task_id="$1"
  local err_type="$2"
  local message="$3"
  curl -sS -m 1.5 -X POST "${MONITOR_SERVER_URL}/api/v1/tasks/${task_id}/event" \
    -H "Content-Type: application/json" \
    -d "{\"severity\":\"error\",\"error_type\":\"${err_type}\",\"message\":\"${message}\"}" \
    >/dev/null 2>&1 || true
}
