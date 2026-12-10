import { SynopticFlowCanvas } from "/static/js/flowCanvas.js";

const RING_CIRCUMFERENCE = 2 * Math.PI * 14; // 87.96

const state = {
  category: "all",
  midTab: "datasets",
  rightTab: "events",
  selectedTaskId: null,
  selectedNodeId: null,
  snapshot: null,
  taskById: new Map(),
  eventSource: null,
  rpsHistory: [],
};

const els = {
  kpiRps: document.getElementById("kpi-rps"),
  sparkLine: document.getElementById("spark-line"),
  sparkArea: document.getElementById("spark-area"),
  kpiSuccess: document.getElementById("kpi-success"),
  ringHealth: document.getElementById("ring-health"),
  kpiActive: document.getElementById("kpi-active"),
  barActive: document.getElementById("bar-active"),
  kpiAttention: document.getElementById("kpi-attention"),
  kpiProcessed: document.getElementById("kpi-processed"),
  kpiOkErr: document.getElementById("kpi-ok-err"),
  kpiCpu: document.getElementById("kpi-cpu"),
  kpiMem: document.getElementById("kpi-mem"),
  barCpu: document.getElementById("bar-cpu"),
  kpiMemPct: document.getElementById("kpi-mem-pct"),
  kpiIncidents: document.getElementById("kpi-incidents"),
  kpiProcsBadge: document.getElementById("kpi-procs-badge"),
  kpiUnreg: document.getElementById("kpi-unreg"),
  vitalClock: document.getElementById("vital-clock"),
  sseBadge: document.getElementById("sse-badge"),
  demoBtn: document.getElementById("btn-demo-toggle"),
  resetBtn: document.getElementById("btn-reset-selection"),
  sdkModal: document.getElementById("sdk-modal"),
  openSdkBtn: document.getElementById("btn-open-sdk"),
  closeSdkBtn: document.getElementById("btn-close-sdk"),
  tasksTbody: document.getElementById("tasks-tbody"),
  tasksCount: document.getElementById("tasks-count"),
  taskTooltip: document.getElementById("task-tooltip"),
  midPanelBody: document.getElementById("mid-panel-body"),
  rightPanelBody: document.getElementById("right-panel-body"),
  flowMeta: document.getElementById("flow-meta"),
};

const flowCanvas = new SynopticFlowCanvas(
  document.getElementById("flow-canvas"),
  document.getElementById("canvas-tooltip"),
  (nodeId) => {
    state.selectedNodeId = nodeId;
    updateSelectionBanner();
  }
);

function escapeHtml(str) {
  return String(str ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

function fmtNum(n) {
  return Number(n || 0).toLocaleString("en-US");
}

function fmtAge(sec) {
  if (sec < 60) return `${Math.round(sec)}s`;
  if (sec < 3600) return `${Math.floor(sec / 60)}m ${Math.round(sec % 60)}s`;
  return `${Math.floor(sec / 3600)}h ${Math.floor((sec % 3600) / 60)}m`;
}

function fmtTime(unixTs) {
  if (!unixTs) return "--:--:--";
  const d = new Date(unixTs * 1000);
  return d.toLocaleTimeString("en-GB", { hour12: false });
}

function setRing(el, pct) {
  if (!el) return;
  const clamped = Math.max(0, Math.min(100, Number(pct || 0)));
  el.style.strokeDashoffset = (RING_CIRCUMFERENCE * (1 - clamped / 100)).toFixed(2);
}

function updateSparkline(rps) {
  state.rpsHistory.push(Number(rps || 0));
  if (state.rpsHistory.length > 24) state.rpsHistory.shift();
  const pts = state.rpsHistory;
  const maxVal = Math.max(10, ...pts) * 1.15;
  const w = 78;
  const h = 28;
  const coords = pts.map((val, idx) => {
    const x = pts.length === 1 ? w : (idx / (pts.length - 1)) * w;
    const y = h - 3 - (val / maxVal) * (h - 7);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });
  const lineStr = coords.join(" ");
  if (els.sparkLine) els.sparkLine.setAttribute("points", lineStr);
  if (els.sparkArea) els.sparkArea.setAttribute("points", `0,${h} ${lineStr} ${w},${h}`);
}

function updateClock() {
  els.vitalClock.textContent = new Date().toLocaleTimeString("en-GB", { hour12: false });
}
setInterval(updateClock, 1000);
updateClock();

function updateSelectionBanner() {
  els.resetBtn.style.display = state.selectedTaskId || state.selectedNodeId ? "inline-flex" : "none";
  if (state.snapshot) {
    renderRightPanel();
  }
}

function renderSnapshot(data) {
  state.snapshot = data;
  state.taskById.clear();
  for (const t of data.tasks || []) {
    state.taskById.set(t.task_id, t);
  }
  const { summary, host, topology, tasks, events } = data;

  // 6 KPI Cards
  els.kpiRps.textContent = `${summary.total_rps.toFixed(1)} rec/s`;
  updateSparkline(summary.total_rps);

  els.kpiSuccess.textContent = `${summary.global_success_rate.toFixed(1)}%`;
  els.kpiSuccess.className = `kpi-num ${summary.global_success_rate < 95 ? "amber" : "emerald"}`;
  setRing(els.ringHealth, summary.global_success_rate);

  els.kpiActive.textContent = `${summary.active_tasks} / ${summary.total_tasks}`;
  const activePct = summary.total_tasks > 0 ? (summary.active_tasks / summary.total_tasks) * 100 : 0;
  els.barActive.style.width = `${activePct.toFixed(1)}%`;
  els.kpiAttention.textContent = `${summary.attention_tasks} 个异常 / 重试中`;

  els.kpiProcessed.textContent = fmtNum(summary.total_processed);
  els.kpiOkErr.textContent = `成功 ${fmtNum(summary.total_success)} · 隔离 ${fmtNum(summary.total_failed)}`;

  els.kpiCpu.textContent = `${host.cpu_percent.toFixed(1)}%`;
  els.kpiMem.textContent = `${host.memory_used_gb}/${host.memory_total_gb} GB`;
  els.barCpu.style.width = `${Math.min(100, host.cpu_percent).toFixed(1)}%`;
  els.kpiMemPct.textContent = `物理内存占用 ${host.memory_percent.toFixed(1)}%`;

  els.kpiIncidents.textContent = String(events.length);
  els.kpiIncidents.className = `kpi-num ${events.length > 0 ? "amber" : "emerald"}`;
  els.kpiProcsBadge.textContent = `TRACKED ${host.tracked_pid_count}`;
  els.kpiUnreg.textContent = `未注册本地脚本 ${host.unregistered_pid_count} 个`;

  els.demoBtn.textContent = summary.demo_enabled ? "DEMO: ON" : "DEMO: OFF";
  els.demoBtn.className = `btn ${summary.demo_enabled ? "btn-demo-on" : ""}`;

  // Topology Canvas
  flowCanvas.updateTopology(topology);
  els.flowMeta.textContent = `${topology.nodes.length} NODES / ${topology.edges.length} STREAMLINES`;

  renderTasks(tasks);
  renderMidPanel();
  renderRightPanel();
}

function renderMidPanel() {
  if (!state.snapshot) return;
  if (state.midTab === "datasets") {
    const datasets = state.snapshot.datasets || [];
    if (!datasets.length) {
      els.midPanelBody.innerHTML = `<div class="empty-state">暂无已注册数据集进度</div>`;
      return;
    }
    els.midPanelBody.innerHTML = datasets
      .map((d) => {
        const total = Math.max(d.expected, d.processed, 1);
        const okPct = Math.min(100, (d.success / total) * 100);
        const errPct = Math.min(100 - okPct, (d.failed / total) * 100);
        return `
          <div class="meter-card">
            <div class="meter-top">
              <span class="meter-title" title="${escapeHtml(d.dataset_name)}">${escapeHtml(d.dataset_name)}</span>
              <span class="meter-val">${d.completeness_pct.toFixed(1)}%</span>
            </div>
            <div class="seg-bar">
              <div class="seg-ok" style="width:${okPct.toFixed(2)}%"></div>
              <div class="seg-err" style="width:${errPct.toFixed(2)}%"></div>
            </div>
            <div class="meter-foot">
              <span>${fmtNum(d.processed)} / ${d.expected > 0 ? fmtNum(d.expected) : "?"} · ERR ${fmtNum(d.failed)}</span>
              <span>${escapeHtml(d.latest_cursor || "init")}</span>
            </div>
          </div>
        `;
      })
      .join("");
  } else {
    const models = state.snapshot.models || [];
    if (!models.length) {
      els.midPanelBody.innerHTML = `<div class="empty-state">当前过滤条件下无活跃模型引擎</div>`;
      return;
    }
    const maxLoad = Math.max(1, ...models.map((m) => m.tokens_per_sec || m.total_rps * 25));
    els.midPanelBody.innerHTML = models
      .map((m) => {
        const loadVal = m.tokens_per_sec || m.total_rps * 25;
        const pct = m.active_tasks > 0 ? Math.max(14, Math.min(100, (loadVal / maxLoad) * 100)) : 5;
        return `
          <div class="meter-card">
            <div class="meter-top">
              <span class="meter-title">${escapeHtml(m.model_name)}</span>
              <span class="status-tag ${escapeHtml(m.status)}">${escapeHtml(m.status)}</span>
            </div>
            <div class="kpi-bar-track">
              <div class="kpi-bar-indigo" style="width:${pct.toFixed(1)}%"></div>
            </div>
            <div class="meter-foot">
              <span>${escapeHtml(m.provider)} · ${m.active_tasks} 活跃任务</span>
              <span>${m.tokens_per_sec > 0 ? `${fmtNum(Math.round(m.tokens_per_sec))} tok/s` : `${m.total_rps.toFixed(1)} rec/s`} · ${m.avg_latency_ms.toFixed(0)}ms</span>
            </div>
          </div>
        `;
      })
      .join("");
  }
}

function renderRightPanel() {
  if (!state.snapshot) return;
  if (state.rightTab === "events") {
    const events = state.snapshot.events || [];
    const filtered = state.selectedTaskId ? events.filter((e) => e.task_id === state.selectedTaskId) : events;
    if (!filtered.length) {
      els.rightPanelBody.innerHTML = `<div class="empty-state">当前选择无失败或异常告警记录</div>`;
      return;
    }
    els.rightPanelBody.innerHTML = filtered
      .map(
        (ev) => `
        <div class="event-card ${escapeHtml(ev.severity)}">
          <div class="event-head">
            <span class="status-tag ${escapeHtml(ev.severity)}">${escapeHtml(ev.error_type)}</span>
            <span style="color:var(--ink-muted)">${escapeHtml(ev.task_name)} @ ${fmtTime(ev.created_at)}</span>
          </div>
          <div class="event-msg">${escapeHtml(ev.message)}</div>
          <div class="meter-foot">
            <span>STAGE: ${escapeHtml(ev.stage)} | CURSOR: ${escapeHtml(ev.cursor_at_error || "-")}</span>
            <span>RETRY ${ev.retry_count}</span>
          </div>
          ${ev.stack_excerpt ? `<div class="event-stack">${escapeHtml(ev.stack_excerpt)}</div>` : ""}
        </div>
      `
      )
      .join("");
  } else {
    const list = state.snapshot.host?.processes || [];
    if (!list.length) {
      els.rightPanelBody.innerHTML = `<div class="empty-state">psutil 未检测到本地脚本运行时进程</div>`;
      return;
    }
    els.rightPanelBody.innerHTML = list
      .map((p) => {
        const cpuW = Math.min(100, Math.max(3, p.cpu_percent));
        return `
        <div class="proc-row">
          <span style="color:var(--accent-cyan)">PID ${p.pid}</span>
          <span class="proc-cmd" title="${escapeHtml(p.cmdline)}">${escapeHtml(p.task_name ? `[${p.task_name}] ${p.cmdline}` : p.cmdline)}</span>
          <div class="proc-bar-wrap">
            <span>${p.cpu_percent.toFixed(1)}%</span>
            <div class="proc-bar"><div style="width:${cpuW.toFixed(0)}%"></div></div>
          </div>
          <span>${p.memory_mb.toFixed(0)} MB</span>
          <span class="status-tag ${p.tracking_state === "TRACKED" ? "tracked" : "unregistered"}">${p.tracking_state}</span>
        </div>
      `;
      })
      .join("");
  }
}

function renderTasks(tasks) {
  els.tasksCount.textContent = `${tasks.length} TASKS`;
  if (!tasks.length) {
    els.tasksTbody.innerHTML = `<tr><td colspan="7" class="empty-state">暂无注册任务，点击右上角「+ 接入脚本」或开启 DEMO 数据流。</td></tr>`;
    return;
  }
  els.tasksTbody.innerHTML = tasks
    .map((t) => {
      const selected = state.selectedTaskId === t.task_id;
      const total = Math.max(t.total_expected, t.processed_records, 1);
      const okPct = Math.min(100, (t.success_records / total) * 100);
      const errPct = Math.min(100 - okPct, (t.failed_records / total) * 100);
      const pidLabel = t.pid && t.pid > 0 ? `PID ${t.pid}` : t.is_simulated ? "SIM" : "API";
      const etaText = t.eta_sec != null ? `ETA ${fmtAge(t.eta_sec)}` : t.stage;
      const descPreview = (t.description || "").trim() || `${t.source_node} -> ${t.dataset_name}`;
      return `
        <tr data-task-id="${escapeHtml(t.task_id)}" class="${selected ? "selected" : ""}">
          <td>
            <div class="task-title">
              <span>${escapeHtml(t.name)}</span>
              <span class="cat-badge">${escapeHtml(t.category)}</span>
            </div>
            <div class="task-desc-inline">${escapeHtml(descPreview)}</div>
          </td>
          <td>
            <span class="status-tag ${escapeHtml(t.status)}">
              <span class="dot ${t.status === "running" ? "emerald pulse" : t.status === "failed" ? "crimson pulse" : t.status === "completed" ? "cyan" : "amber pulse"}"></span>
              ${escapeHtml(t.status)}
            </span>
          </td>
          <td class="mono">
            <div>${escapeHtml(t.model_name)}</div>
            <div class="task-sub">${escapeHtml(t.model_provider)}</div>
          </td>
          <td>
            <div class="inline-progress">
              <div class="inline-progress-meta">
                <span>${t.progress_pct.toFixed(1)}%</span>
                <span>${fmtNum(t.processed_records)}/${t.total_expected > 0 ? fmtNum(t.total_expected) : "?"}</span>
              </div>
              <div class="seg-bar">
                <div class="seg-ok" style="width:${okPct.toFixed(2)}%"></div>
                <div class="seg-err" style="width:${errPct.toFixed(2)}%"></div>
              </div>
            </div>
          </td>
          <td class="mono">
            <span style="color:var(--status-nominal-bright)">${fmtNum(t.success_records)}</span>
            <span style="color:var(--ink-muted)">/</span>
            <span style="color:${t.failed_records > 0 ? "var(--status-crimson-bright)" : "var(--ink-muted)"}">${fmtNum(t.failed_records)}</span>
            <div class="task-sub">${t.success_rate.toFixed(1)}% OK</div>
          </td>
          <td class="mono">
            <div style="color:var(--accent-cyan)">${t.rps.toFixed(1)} rec/s</div>
            <div class="task-sub">${escapeHtml(etaText)} | ${escapeHtml(t.current_cursor)}</div>
          </td>
          <td class="mono">
            <div>${pidLabel}</div>
            <div class="task-sub">${t.process_mem_mb != null ? `${t.process_mem_mb} MB` : `HB ${t.heartbeat_age_sec}s`}</div>
          </td>
        </tr>
      `;
    })
    .join("");
}

function showTaskTooltip(task, clientX, clientY) {
  if (!task || !els.taskTooltip) return;
  const desc = (task.description || "").trim() || "暂未填写任务说明（接入时传入 description 字段即可展示详细用途注释）";
  els.taskTooltip.innerHTML = `
    <div class="task-tooltip-head">
      <span class="task-tooltip-title">${escapeHtml(task.name)}</span>
      <span class="status-tag ${escapeHtml(task.status)}">${escapeHtml(task.category)} / ${escapeHtml(task.status)}</span>
    </div>
    <div class="task-tooltip-desc">${escapeHtml(desc)}</div>
    <div class="task-tooltip-meta">
      <div><strong>数据链路:</strong> ${escapeHtml(task.source_node)} → ${escapeHtml(task.worker_node)} → ${escapeHtml(task.model_name)} → ${escapeHtml(task.dataset_name)}</div>
      <div><strong>当前阶段:</strong> ${escapeHtml(task.stage)} | <strong>游标:</strong> ${escapeHtml(task.current_cursor || "-")}</div>
      <div><strong>最近日志:</strong> ${escapeHtml(task.recent_log || "-")}</div>
      ${task.cmdline ? `<div><strong>启动命令:</strong> ${escapeHtml(task.cmdline)}</div>` : ""}
    </div>
  `;
  els.taskTooltip.style.display = "block";
  const tipW = 370;
  const tipH = els.taskTooltip.offsetHeight || 190;
  const left = Math.min(window.innerWidth - tipW - 14, clientX + 18);
  const top = clientY + tipH + 16 > window.innerHeight ? Math.max(12, clientY - tipH - 12) : clientY + 14;
  els.taskTooltip.style.left = `${Math.max(12, left)}px`;
  els.taskTooltip.style.top = `${top}px`;
}

function hideTaskTooltip() {
  if (els.taskTooltip) els.taskTooltip.style.display = "none";
}

function connectStream() {
  if (state.eventSource) {
    state.eventSource.close();
  }
  const url = `/api/v1/stream?category=${encodeURIComponent(state.category)}`;
  const es = new EventSource(url);
  state.eventSource = es;

  es.onopen = () => {
    els.sseBadge.innerHTML = `<span class="dot emerald pulse"></span>LIVE 1Hz`;
    els.sseBadge.className = "live-pill";
  };

  es.onmessage = (evt) => {
    try {
      renderSnapshot(JSON.parse(evt.data));
    } catch (err) {
      console.error("Snapshot parse error:", err);
    }
  };

  es.onerror = () => {
    els.sseBadge.innerHTML = `<span class="dot amber pulse"></span>RECONNECT`;
    els.sseBadge.className = "live-pill warning";
  };
}

// Navigation Category Tabs
document.querySelectorAll(".nav-tab[data-cat]").forEach((btn) => {
  btn.addEventListener("click", () => {
    document.querySelectorAll(".nav-tab[data-cat]").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.category = btn.dataset.cat;
    connectStream();
  });
});

// Sub-panel Tabs
document.querySelectorAll(".sub-tab[data-mid-tab]").forEach((btn) => {
  btn.addEventListener("click", () => {
    document.querySelectorAll(".sub-tab[data-mid-tab]").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.midTab = btn.dataset.midTab;
    renderMidPanel();
  });
});

document.querySelectorAll(".sub-tab[data-right-tab]").forEach((btn) => {
  btn.addEventListener("click", () => {
    document.querySelectorAll(".sub-tab[data-right-tab]").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.rightTab = btn.dataset.rightTab;
    renderRightPanel();
  });
});

els.tasksTbody.addEventListener("click", (e) => {
  const row = e.target.closest("tr[data-task-id]");
  if (!row) return;
  const tid = row.dataset.taskId;
  state.selectedTaskId = state.selectedTaskId === tid ? null : tid;
  flowCanvas.setSelectedTask(state.selectedTaskId);
  if (state.snapshot) renderTasks(state.snapshot.tasks);
  updateSelectionBanner();
});

els.tasksTbody.addEventListener("mousemove", (e) => {
  const row = e.target.closest("tr[data-task-id]");
  if (!row) {
    hideTaskTooltip();
    return;
  }
  showTaskTooltip(state.taskById.get(row.dataset.taskId), e.clientX, e.clientY);
});

els.tasksTbody.addEventListener("mouseleave", hideTaskTooltip);

els.resetBtn.addEventListener("click", () => {
  state.selectedTaskId = null;
  state.selectedNodeId = null;
  flowCanvas.setSelectedTask(null);
  flowCanvas.selectedNodeId = null;
  if (state.snapshot) renderTasks(state.snapshot.tasks);
  updateSelectionBanner();
});

els.demoBtn.addEventListener("click", async () => {
  await fetch("/api/v1/simulator/toggle", { method: "POST" });
  const res = await fetch(`/api/v1/dashboard/snapshot?category=${encodeURIComponent(state.category)}`);
  renderSnapshot(await res.json());
});

els.openSdkBtn.addEventListener("click", () => els.sdkModal.classList.add("open"));
els.closeSdkBtn.addEventListener("click", () => els.sdkModal.classList.remove("open"));
els.sdkModal.addEventListener("click", (e) => {
  if (e.target === els.sdkModal) els.sdkModal.classList.remove("open");
});

fetch(`/api/v1/dashboard/snapshot?category=${encodeURIComponent(state.category)}`)
  .then((r) => r.json())
  .then(renderSnapshot)
  .catch(() => {});

connectStream();
