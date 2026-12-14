/**
 * CRAWLER FLOW — Full-Width Luminous Data Lifecycle Topology Canvas
 * Renders icon-badged dark glass node cards across 4 spacious tiers,
 * multi-stop luminous Bezier ribbons (Cyan / Indigo / Emerald / Amber / Crimson),
 * and glowing orb packets gliding along active data channels.
 */

const TIER_ACCENTS = [
  { main: "#38BDF8", bg: "rgba(56, 189, 248, 0.16)", border: "rgba(56, 189, 248, 0.45)" },
  { main: "#818CF8", bg: "rgba(129, 140, 248, 0.16)", border: "rgba(129, 140, 248, 0.45)" },
  { main: "#22D3EE", bg: "rgba(34, 211, 238, 0.16)", border: "rgba(34, 211, 238, 0.45)" },
  { main: "#34D399", bg: "rgba(52, 211, 153, 0.16)", border: "rgba(52, 211, 153, 0.45)" },
];

const STATUS_OVERRIDE = {
  retrying: { main: "#FBBF24", bg: "rgba(245, 158, 11, 0.18)", border: "rgba(251, 191, 36, 0.52)" },
  stalled: { main: "#FBBF24", bg: "rgba(245, 158, 11, 0.18)", border: "rgba(251, 191, 36, 0.52)" },
  failed: { main: "#FB7185", bg: "rgba(244, 63, 94, 0.20)", border: "rgba(251, 113, 133, 0.58)" },
  stopped: { main: "#75849A", bg: "rgba(117, 132, 154, 0.15)", border: "rgba(148, 163, 184, 0.32)" },
};

export class SynopticFlowCanvas {
  constructor(canvas, tooltipEl, onSelectNode) {
    this.canvas = canvas;
    this.ctx = canvas.getContext("2d");
    this.tooltipEl = tooltipEl;
    this.onSelectNode = onSelectNode;

    this.nodes = [];
    this.edges = [];
    this.nodePositions = new Map();
    this.particles = [];
    this.selectedTaskId = null;
    this.selectedNodeId = null;
    this.hoveredNodeId = null;
    this.width = 1280;
    this.height = 410;
    this.lastFrameTs = performance.now();

    this._bindEvents();
    this._resize();
    this._loop(performance.now());
  }

  _bindEvents() {
    window.addEventListener("resize", () => this._resize());

    this.canvas.addEventListener("mousemove", (e) => {
      const rect = this.canvas.getBoundingClientRect();
      const mx = e.clientX - rect.left;
      const my = e.clientY - rect.top;
      const hit = this._hitTestNode(mx, my);
      this.hoveredNodeId = hit ? hit.id : null;
      this.canvas.style.cursor = hit ? "pointer" : "crosshair";

      if (hit) {
        const theme = this._nodeTheme(hit);
        const descs = (hit.task_descriptions || [])
          .slice(0, 3)
          .map((d) => `<div style="margin-top:4px;color:#CBD5E1;font-size:10px;line-height:1.35;">· ${this._escape(d)}</div>`)
          .join("");
        this.tooltipEl.style.display = "block";
        const tx = Math.min(rect.width - 280, mx + 16);
        const ty = Math.max(10, my - 18);
        this.tooltipEl.style.left = `${tx}px`;
        this.tooltipEl.style.top = `${ty}px`;
        this.tooltipEl.innerHTML = `
          <div style="color:${theme.main};font-weight:600;margin-bottom:5px;border-bottom:1px solid rgba(148,163,184,0.16);padding-bottom:4px;">${this._escape(hit.label)}</div>
          <div style="display:flex;justify-content:space-between;gap:12px;"><span>STATE</span><span style="color:${theme.main}">${hit.status.toUpperCase()}</span></div>
          <div style="display:flex;justify-content:space-between;gap:12px;"><span>FLUX RATE</span><span>${hit.rps.toFixed(1)} rec/s</span></div>
          <div style="display:flex;justify-content:space-between;gap:12px;"><span>QUARANTINED</span><span style="color:${hit.errors > 0 ? "#FB7185" : "#B8C5D6"}">${hit.errors}</span></div>
          <div style="display:flex;justify-content:space-between;gap:12px;"><span>PIPELINES</span><span>${hit.task_ids.length}</span></div>
          ${descs ? `<div style="margin-top:5px;padding-top:4px;border-top:1px solid rgba(148,163,184,0.14);">${descs}</div>` : ""}
        `;
      } else {
        this.tooltipEl.style.display = "none";
      }
    });

    this.canvas.addEventListener("mouseleave", () => {
      this.hoveredNodeId = null;
      this.tooltipEl.style.display = "none";
    });

    this.canvas.addEventListener("click", (e) => {
      const rect = this.canvas.getBoundingClientRect();
      const hit = this._hitTestNode(e.clientX - rect.left, e.clientY - rect.top);
      if (hit) {
        this.selectedNodeId = this.selectedNodeId === hit.id ? null : hit.id;
        if (this.onSelectNode) this.onSelectNode(this.selectedNodeId);
      } else if (this.selectedNodeId) {
        this.selectedNodeId = null;
        if (this.onSelectNode) this.onSelectNode(null);
      }
    });
  }

  _resize() {
    const parent = this.canvas.parentElement;
    if (!parent) return;
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    const w = Math.max(480, parent.clientWidth);
    const h = Math.max(300, parent.clientHeight);
    this.width = w;
    this.height = h;
    this.canvas.width = Math.floor(w * dpr);
    this.canvas.height = Math.floor(h * dpr);
    this.ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    this._layoutNodes();
  }

  updateTopology(topology) {
    this.nodes = topology?.nodes || [];
    this.edges = topology?.edges || [];
    this._layoutNodes();
    this._syncParticles();
  }

  setSelectedTask(taskId) {
    this.selectedTaskId = taskId;
  }

  _nodeTheme(node) {
    if (STATUS_OVERRIDE[node.status]) return STATUS_OVERRIDE[node.status];
    return TIER_ACCENTS[Math.max(0, Math.min(3, node.tier ?? 0))];
  }

  _layoutNodes() {
    this.nodePositions.clear();
    const tiers = [[], [], [], []];
    for (const n of this.nodes) {
      const t = Math.max(0, Math.min(3, n.tier ?? 0));
      tiers[t].push(n);
    }

    const cardW = Math.max(150, Math.min(220, this.width * 0.145));
    const marginX = cardW * 0.5 + 32;
    const usableW = Math.max(240, this.width - marginX * 2);
    const colXs = [0, 1, 2, 3].map((i) => marginX + (usableW * i) / 3);

    const padY = 22;
    const usableH = Math.max(180, this.height - padY * 2);

    tiers.forEach((group, tierIdx) => {
      const count = group.length;
      if (!count) return;
      const maxCardH = Math.min(46, Math.floor((usableH - Math.max(0, count - 1) * 12) / count));
      const cardH = Math.max(28, maxCardH);
      const totalH = count * cardH + Math.max(0, count - 1) * 14;
      const startY = padY + Math.max(0, (usableH - totalH) / 2);

      group.forEach((node, idx) => {
        const cy =
          count === 1
            ? padY + usableH * 0.5
            : startY + idx * ((usableH - cardH) / Math.max(1, count - 1)) + cardH * 0.5;
        this.nodePositions.set(node.id, {
          ...node,
          x: colXs[tierIdx],
          y: Math.min(this.height - padY - cardH * 0.5, Math.max(padY + cardH * 0.5, cy)),
          w: cardW,
          h: cardH,
        });
      });
    });
  }

  _syncParticles() {
    const desired = [];
    for (const edge of this.edges) {
      const count = edge.rps > 0 ? Math.min(7, Math.max(3, Math.round(edge.rps / 14))) : 1;
      for (let i = 0; i < count; i++) {
        desired.push({
          edge,
          t: (i / count + Math.random() * 0.15) % 1,
          speed: edge.rps > 0 ? 0.13 + Math.min(0.32, edge.rps / 160) : 0.035,
          size: edge.rps > 35 ? 2.8 : 2.2,
        });
      }
    }
    if (Math.abs(this.particles.length - desired.length) > 8 || this.particles.length === 0) {
      this.particles = desired;
    } else {
      for (let i = 0; i < this.particles.length; i++) {
        const edge = this.edges[i % Math.max(1, this.edges.length)];
        if (edge) {
          this.particles[i].edge = edge;
          this.particles[i].speed = edge.rps > 0 ? 0.13 + Math.min(0.32, edge.rps / 160) : 0.035;
        }
      }
    }
  }

  _hitTestNode(mx, my) {
    for (const node of this.nodePositions.values()) {
      if (
        mx >= node.x - node.w * 0.5 - 4 &&
        mx <= node.x + node.w * 0.5 + 4 &&
        my >= node.y - node.h * 0.5 - 3 &&
        my <= node.y + node.h * 0.5 + 3
      ) {
        return node;
      }
    }
    return null;
  }

  _edgeMatchesSelection(edge) {
    if (this.selectedTaskId) return edge.task_ids.includes(this.selectedTaskId);
    if (this.selectedNodeId) return edge.source === this.selectedNodeId || edge.target === this.selectedNodeId;
    return true;
  }

  _nodeMatchesSelection(node) {
    if (this.selectedTaskId) return node.task_ids.includes(this.selectedTaskId);
    if (this.selectedNodeId) {
      if (node.id === this.selectedNodeId) return true;
      return this.edges.some(
        (e) =>
          (e.source === this.selectedNodeId && e.target === node.id) ||
          (e.target === this.selectedNodeId && e.source === node.id)
      );
    }
    return true;
  }

  _edgeEndpoints(src, dst) {
    const p0 = { x: src.x + src.w * 0.5, y: src.y };
    const p3 = { x: dst.x - dst.w * 0.5, y: dst.y };
    const dx = Math.max(40, (p3.x - p0.x) * 0.52);
    return {
      p0,
      p1: { x: p0.x + dx, y: p0.y },
      p2: { x: p3.x - dx, y: p3.y },
      p3,
    };
  }

  _cubicPoint(p0, p1, p2, p3, t) {
    const u = 1 - t;
    const tt = t * t;
    const uu = u * u;
    return {
      x: uu * u * p0.x + 3 * uu * t * p1.x + 3 * u * tt * p2.x + tt * t * p3.x,
      y: uu * u * p0.y + 3 * uu * t * p1.y + 3 * u * tt * p2.y + tt * t * p3.y,
    };
  }

  _edgeColors(src, dst, edge) {
    if (edge.status === "failed") return { a: "#FB7185", b: "#F43F5E" };
    if (edge.status === "retrying" || edge.status === "stalled") return { a: "#FBBF24", b: "#F59E0B" };
    const c1 = (TIER_ACCENTS[src.tier] || TIER_ACCENTS[0]).main;
    const c2 = (TIER_ACCENTS[dst.tier] || TIER_ACCENTS[3]).main;
    return { a: c1, b: c2 };
  }

  _drawBackgroundGrid(ctx) {
    const step = 48;
    ctx.strokeStyle = "rgba(148, 163, 184, 0.03)";
    ctx.lineWidth = 1;
    ctx.beginPath();
    for (let x = step; x < this.width; x += step) {
      ctx.moveTo(x, 0);
      ctx.lineTo(x, this.height);
    }
    for (let y = step; y < this.height; y += step) {
      ctx.moveTo(0, y);
      ctx.lineTo(this.width, y);
    }
    ctx.stroke();
  }

  _drawTierIcon(ctx, tier, cx, cy, color) {
    ctx.save();
    ctx.strokeStyle = color;
    ctx.fillStyle = color;
    ctx.lineWidth = 1.4;
    if (tier === 0) {
      // Globe / Source
      ctx.beginPath();
      ctx.arc(cx, cy, 6.5, 0, Math.PI * 2);
      ctx.stroke();
      ctx.beginPath();
      ctx.ellipse(cx, cy, 3, 6.5, 0, 0, Math.PI * 2);
      ctx.stroke();
      ctx.beginPath();
      ctx.moveTo(cx - 6.5, cy);
      ctx.lineTo(cx + 6.5, cy);
      ctx.stroke();
    } else if (tier === 1) {
      // Worker Cluster / Node Hub
      ctx.beginPath();
      ctx.arc(cx, cy, 2.5, 0, Math.PI * 2);
      ctx.fill();
      for (let a = 0; a < 6; a++) {
        const ang = (a * Math.PI) / 3;
        ctx.beginPath();
        ctx.moveTo(cx + Math.cos(ang) * 2.5, cy + Math.sin(ang) * 2.5);
        ctx.lineTo(cx + Math.cos(ang) * 6.5, cy + Math.sin(ang) * 6.5);
        ctx.stroke();
      }
    } else if (tier === 2) {
      // AI Model / Compute Core
      ctx.strokeRect(cx - 4.5, cy - 4.5, 9, 9);
      ctx.beginPath();
      ctx.arc(cx, cy, 1.8, 0, Math.PI * 2);
      ctx.fill();
      [-2.5, 2.5].forEach((d) => {
        ctx.beginPath();
        ctx.moveTo(cx + d, cy - 4.5);
        ctx.lineTo(cx + d, cy - 7);
        ctx.moveTo(cx + d, cy + 4.5);
        ctx.lineTo(cx + d, cy + 7);
        ctx.stroke();
      });
    } else {
      // Database Cylinder / Target Sink
      ctx.beginPath();
      ctx.ellipse(cx, cy - 4, 5.5, 2.2, 0, 0, Math.PI * 2);
      ctx.stroke();
      ctx.beginPath();
      ctx.moveTo(cx - 5.5, cy - 4);
      ctx.lineTo(cx - 5.5, cy + 4);
      ctx.ellipse(cx, cy + 4, 5.5, 2.2, 0, Math.PI, 0, true);
      ctx.lineTo(cx + 5.5, cy - 4);
      ctx.stroke();
    }
    ctx.restore();
  }

  _loop(ts) {
    const dt = Math.min(0.05, (ts - this.lastFrameTs) / 1000);
    this.lastFrameTs = ts;

    const ctx = this.ctx;
    ctx.clearRect(0, 0, this.width, this.height);
    this._drawBackgroundGrid(ctx);

    // 1. Multi-Layered Luminous Bezier Ribbons
    for (const edge of this.edges) {
      const src = this.nodePositions.get(edge.source);
      const dst = this.nodePositions.get(edge.target);
      if (!src || !dst) continue;

      const active = this._edgeMatchesSelection(edge);
      const { p0, p1, p2, p3 } = this._edgeEndpoints(src, dst);
      const cols = this._edgeColors(src, dst, edge);

      const grad = ctx.createLinearGradient(p0.x, p0.y, p3.x, p3.y);
      grad.addColorStop(0, cols.a);
      grad.addColorStop(1, cols.b);

      ctx.save();
      if (edge.rps > 0 && active) {
        // Outer luminous stream halo
        ctx.globalAlpha = 0.16;
        ctx.strokeStyle = grad;
        ctx.lineWidth = edge.rps > 40 ? 9 : 6;
        ctx.beginPath();
        ctx.moveTo(p0.x, p0.y);
        ctx.bezierCurveTo(p1.x, p1.y, p2.x, p2.y, p3.x, p3.y);
        ctx.stroke();
      }

      // Inner bright core ribbon
      ctx.globalAlpha = active ? (edge.rps > 0 ? 0.62 : 0.24) : 0.06;
      ctx.strokeStyle = grad;
      ctx.lineWidth = edge.rps > 40 ? 2.2 : 1.5;
      if (edge.status === "completed" || edge.rps === 0) ctx.setLineDash([5, 5]);
      ctx.beginPath();
      ctx.moveTo(p0.x, p0.y);
      ctx.bezierCurveTo(p1.x, p1.y, p2.x, p2.y, p3.x, p3.y);
      ctx.stroke();
      ctx.restore();
    }

    // 2. Glowing Orb Flow Particles
    for (const p of this.particles) {
      const edge = p.edge;
      const src = this.nodePositions.get(edge.source);
      const dst = this.nodePositions.get(edge.target);
      if (!src || !dst) continue;

      p.t += dt * p.speed;
      if (p.t > 1) p.t -= 1;

      const active = this._edgeMatchesSelection(edge);
      const { p0, p1, p2, p3 } = this._edgeEndpoints(src, dst);
      const cols = this._edgeColors(src, dst, edge);
      const pos = this._cubicPoint(p0, p1, p2, p3, p.t);
      const tail = this._cubicPoint(p0, p1, p2, p3, Math.max(0, p.t - 0.045));

      ctx.save();
      ctx.globalAlpha = active ? (edge.rps > 0 ? 0.95 : 0.35) : 0.07;

      const trailGrad = ctx.createLinearGradient(tail.x, tail.y, pos.x, pos.y);
      trailGrad.addColorStop(0, "rgba(255,255,255,0)");
      trailGrad.addColorStop(1, cols.b);
      ctx.strokeStyle = trailGrad;
      ctx.lineWidth = p.size * 1.1;
      ctx.lineCap = "round";
      ctx.beginPath();
      ctx.moveTo(tail.x, tail.y);
      ctx.lineTo(pos.x, pos.y);
      ctx.stroke();

      ctx.shadowColor = cols.b;
      ctx.shadowBlur = 10;
      ctx.fillStyle = "#FFFFFF";
      ctx.beginPath();
      ctx.arc(pos.x, pos.y, p.size, 0, Math.PI * 2);
      ctx.fill();
      ctx.restore();
    }

    // 3. Icon-Badged Rounded Glass Node Cards
    for (const node of this.nodePositions.values()) {
      const matched = this._nodeMatchesSelection(node);
      const isHovered = this.hoveredNodeId === node.id;
      const isSelected = this.selectedNodeId === node.id;
      const theme = this._nodeTheme(node);

      const left = node.x - node.w * 0.5;
      const top = node.y - node.h * 0.5;

      ctx.save();
      ctx.globalAlpha = matched ? 1.0 : 0.22;

      ctx.fillStyle = isSelected || isHovered ? "#17233B" : "#101829";
      ctx.strokeStyle = isSelected || isHovered ? "#F8FAFC" : theme.border;
      ctx.lineWidth = isSelected || isHovered ? 1.6 : 1;
      if (isSelected || isHovered || node.status === "failed") {
        ctx.shadowColor = theme.main;
        ctx.shadowBlur = 12;
      }
      ctx.beginPath();
      ctx.roundRect(left, top, node.w, node.h, 8);
      ctx.fill();
      ctx.stroke();
      ctx.shadowBlur = 0;

      // Left Colored Icon Badge
      const badgeSize = Math.min(26, node.h - 8);
      const bx = left + 6;
      const by = node.y - badgeSize * 0.5;
      ctx.fillStyle = theme.bg;
      ctx.strokeStyle = theme.border;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.roundRect(bx, by, badgeSize, badgeSize, 6);
      ctx.fill();
      ctx.stroke();

      this._drawTierIcon(ctx, node.tier, bx + badgeSize * 0.5, node.y, theme.main);

      // Port dots
      if (node.tier > 0) {
        ctx.fillStyle = "#090E1A";
        ctx.strokeStyle = theme.main;
        ctx.lineWidth = 1.4;
        ctx.beginPath();
        ctx.arc(left, node.y, 3, 0, Math.PI * 2);
        ctx.fill();
        ctx.stroke();
      }
      if (node.tier < 3) {
        ctx.fillStyle = theme.main;
        ctx.beginPath();
        ctx.arc(left + node.w, node.y, 3, 0, Math.PI * 2);
        ctx.fill();
      }

      // Text inside node card (title + flux metric)
      const textX = bx + badgeSize + 8;
      const maxTextW = node.w - (badgeSize + 20);
      ctx.font = "600 10.5px 'Geist', 'Segoe UI', sans-serif";
      let title = node.label;
      if (ctx.measureText(title).width > maxTextW) {
        while (title.length > 4 && ctx.measureText(`${title}..`).width > maxTextW) {
          title = title.slice(0, -1);
        }
        title = `${title}..`;
      }
      ctx.fillStyle = "#F1F5F9";
      ctx.textAlign = "left";
      ctx.textBaseline = "middle";

      if (node.h >= 34) {
        ctx.fillText(title, textX, node.y - 6);
        ctx.font = "500 9.5px 'JetBrains Mono', Consolas, monospace";
        ctx.fillStyle = node.rps > 0 ? theme.main : "#75849A";
        const sub = node.rps > 0 ? `${node.rps.toFixed(1)} rec/s` : node.status.toUpperCase();
        ctx.fillText(sub, textX, node.y + 8);
      } else {
        ctx.fillText(title, textX, node.y + 0.5);
      }

      ctx.restore();
    }

    requestAnimationFrame((nextTs) => this._loop(nextTs));
  }

  _escape(str) {
    return String(str).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  }
}
