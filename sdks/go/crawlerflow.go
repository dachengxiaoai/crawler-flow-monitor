// Zero-dependency Go SDK for Crawler Flow Monitor (uses standard library only).
// Fail-open design: 1.5s HTTP timeout, errors ignored so business pipelines never block.
package crawlerflow

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

type TaskConfig struct {
	TaskID        string
	Name          string
	Category      string // crawler | etl_sync | llm_extract | batch_script
	SourceNode    string
	WorkerNode    string
	ModelName     string
	ModelProvider string
	TargetNode    string
	DatasetName   string
	TotalExpected int64
	Description   string
	MonitorURL    string
	RestartCmd    string
}

type Task struct {
	cfg        TaskConfig
	baseURL    string
	httpClient *http.Client
	mu         sync.Mutex
	processed  int64
	success    int64
	failed     int64
	cursor     string
	stage      string
	lastTime   time.Time
	lastCount  int64
}

func NewTask(cfg TaskConfig) *Task {
	base := cfg.MonitorURL
	if base == "" {
		base = os.Getenv("MONITOR_SERVER_URL")
	}
	if base == "" {
		base = "http://127.0.0.1:8765"
	}
	if cfg.Category == "" {
		cfg.Category = "crawler"
	}
	if cfg.SourceNode == "" {
		cfg.SourceNode = "go.source"
	}
	if cfg.WorkerNode == "" {
		cfg.WorkerNode = "worker." + cfg.Name
	}
	if cfg.ModelName == "" {
		cfg.ModelName = "Go-Worker-Engine"
	}
	if cfg.ModelProvider == "" {
		cfg.ModelProvider = "golang"
	}
	if cfg.DatasetName == "" {
		cfg.DatasetName = cfg.Name
	}
	if cfg.TargetNode == "" {
		cfg.TargetNode = "dataset." + cfg.DatasetName
	}

	return &Task{
		cfg:        cfg,
		baseURL:    strings.TrimRight(base, "/"),
		httpClient: &http.Client{Timeout: 1500 * time.Millisecond},
		cursor:     "init",
		stage:      "INIT",
		lastTime:   time.Now(),
	}
}

func (t *Task) postJSON(path string, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		return
	}
	req, err := http.NewRequest(http.MethodPost, t.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.httpClient.Do(req)
	if err == nil && resp != nil {
		_ = resp.Body.Close()
	}
}

func (t *Task) Register() {
	cwd, _ := os.Getwd()
	cmd := strings.Join(os.Args, " ")
	restartCmd := t.cfg.RestartCmd
	if restartCmd == "" {
		restartCmd = cmd
	}
	t.postJSON("/api/v1/tasks/register", map[string]any{
		"task_id":        t.cfg.TaskID,
		"name":           t.cfg.Name,
		"category":       t.cfg.Category,
		"pid":            os.Getpid(),
		"cmdline":        cmd,
		"cwd":            cwd,
		"restart_cmd":    restartCmd,
		"source_node":    t.cfg.SourceNode,
		"worker_node":    t.cfg.WorkerNode,
		"model_name":     t.cfg.ModelName,
		"model_provider": t.cfg.ModelProvider,
		"target_node":    t.cfg.TargetNode,
		"dataset_name":   t.cfg.DatasetName,
		"total_expected": t.cfg.TotalExpected,
		"description":    t.cfg.Description,
	})
}

func (t *Task) Tick(okDelta, errDelta int64, cursor, stage, recentLog string) {
	t.mu.Lock()
	t.success += okDelta
	t.failed += errDelta
	t.processed += okDelta + errDelta
	if cursor != "" {
		t.cursor = cursor
	}
	if stage != "" {
		t.stage = stage
	}
	now := time.Now()
	dt := now.Sub(t.lastTime).Seconds()
	if dt < 0.05 {
		dt = 0.05
	}
	rps := float64(t.processed-t.lastCount) / dt
	t.lastTime = now
	t.lastCount = t.processed

	payload := map[string]any{
		"status":            "running",
		"processed_records": t.processed,
		"success_records":   t.success,
		"failed_records":    t.failed,
		"current_cursor":    t.cursor,
		"rps":               rps,
		"stage":             t.stage,
		"recent_log":        recentLog,
	}
	t.mu.Unlock()
	t.postJSON("/api/v1/tasks/"+t.cfg.TaskID+"/heartbeat", payload)
}

func (t *Task) ReportError(errType, message, stack string) {
	t.postJSON("/api/v1/tasks/"+t.cfg.TaskID+"/event", map[string]any{
		"severity":        "error",
		"error_type":      errType,
		"stage":           t.stage,
		"cursor_at_error": t.cursor,
		"message":         message,
		"stack_excerpt":   stack,
	})
}

func (t *Task) Complete(status, summary string) {
	if status != "failed" {
		status = "completed"
	}
	t.postJSON("/api/v1/tasks/"+t.cfg.TaskID+"/complete", map[string]any{
		"status":            status,
		"processed_records": t.processed,
		"success_records":   t.success,
		"failed_records":    t.failed,
		"current_cursor":    t.cursor,
		"summary":           summary,
	})
}
