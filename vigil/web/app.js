/* Vigil 控制台：零依赖单页，所有数据来自 /api/v1。 */
(() => {
  "use strict";

  const API = "/api/v1";
  const state = {
    token: localStorage.getItem("vigil-token") || "dev-admin-token",
    tab: "overview",
    lastQuery: null,
    alerts: [],
  };

  const $ = (sel) => document.querySelector(sel);
  const el = (id) => document.getElementById(id);

  // ---------------------------------------------------------------- utilities
  function fmtTime(ms, withSeconds = true) {
    if (ms === null || ms === undefined) return "-";
    const d = new Date(Number(ms));
    const pad = (n) => String(n).padStart(2, "0");
    const base = `${pad(d.getHours())}:${pad(d.getMinutes())}`;
    return withSeconds ? `${base}:${pad(d.getSeconds())}` : base;
  }

  function fmtDuration(ms) {
    if (ms === null || ms === undefined) return "-";
    const s = Math.max(0, Math.round(Number(ms) / 1000));
    if (s < 60) return `${s}s`;
    if (s < 3600) return `${Math.floor(s / 60)}m${s % 60 ? " " + (s % 60) + "s" : ""}`;
    return `${Math.floor(s / 3600)}h${Math.floor((s % 3600) / 60)}m`;
  }

  function fmtNum(value) {
    if (value === null || value === undefined) return "-";
    const n = Number(value);
    if (!Number.isFinite(n)) return String(value);
    if (Math.abs(n) >= 1000) return n.toFixed(0);
    if (Math.abs(n) >= 10) return n.toFixed(2);
    return n.toFixed(4).replace(/0+$/, "").replace(/\.$/, "");
  }

  function labelText(labels) {
    const entries = Object.entries(labels || {}).filter(([k]) => k !== "__name__");
    const name = (labels || {})["__name__"] || "";
    if (!entries.length) return name || "{}";
    const body = entries.map(([k, v]) => `${k}="${v}"`).join(", ");
    return name ? `${name}{${body}}` : `{${body}}`;
  }

  let toastTimer = null;
  function toast(message, isError = false) {
    const node = el("toast");
    node.textContent = message;
    node.className = `toast show${isError ? " error" : ""}`;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => (node.className = "toast"), 3200);
  }

  async function api(path, options = {}) {
    const headers = Object.assign(
      { "X-API-Token": state.token, "Content-Type": "application/json" },
      options.headers || {}
    );
    const response = await fetch(API + path, { ...options, headers });
    const text = await response.text();
    let data = null;
    try {
      data = text ? JSON.parse(text) : null;
    } catch (err) {
      data = { detail: text };
    }
    if (!response.ok) {
      const detail = (data && data.detail) || `HTTP ${response.status}`;
      throw new Error(typeof detail === "string" ? detail : JSON.stringify(detail));
    }
    return data;
  }

  function table(node, headers, rows) {
    if (!rows.length) {
      node.innerHTML = `<tbody><tr><td class="empty">暂无数据</td></tr></tbody>`;
      return;
    }
    const head = `<thead><tr>${headers.map((h) => `<th>${h}</th>`).join("")}</tr></thead>`;
    node.innerHTML = head + `<tbody>${rows.join("")}</tbody>`;
  }

  // ------------------------------------------------------------------ routing
  function switchTab(name, pushHash = true) {
    state.tab = name;
    if (pushHash && location.hash !== `#${name}`) {
      history.replaceState(null, "", `#${name}`);
    }
    document.querySelectorAll("#tabs button").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.tab === name);
    });
    document.querySelectorAll(".panel").forEach((panel) => {
      panel.classList.toggle("active", panel.id === `tab-${name}`);
    });
    loadTab(name);
  }

  function loadTab(name) {
    const loaders = {
      overview: loadOverview,
      explore: () => (state.lastQuery ? runQuery() : runQuery()),
      rules: loadRules,
      alerts: loadAlerts,
      silences: loadSilences,
      channels: loadChannels,
      notifications: loadNotifications,
      audit: loadAudit,
    };
    const fn = loaders[name];
    if (!fn) return;
    Promise.resolve(fn()).catch((err) => toast(err.message, true));
  }

  async function checkIdentity() {
    try {
      const me = await api("/whoami");
      el("whoami").textContent = `${me.actor} · ${me.role}`;
      el("whoami").classList.add("ok");
    } catch (err) {
      el("whoami").textContent = "未连接";
      el("whoami").classList.remove("ok");
    }
  }

  // ----------------------------------------------------------------- overview
  async function loadOverview() {
    const [data, stats] = await Promise.all([api("/overview"), api("/self/stats")]);
    const storage = data.storage;
    const cards = [
      { label: "序列数", value: data.series, foot: `${data.metrics.length} 个指标名` },
      { label: "规则", value: data.rules, foot: `${data.enabled_rules} 条启用` },
      { label: "Firing 告警", value: data.alerts.firing, foot: `${data.alerts.pending} pending`, alert: data.alerts.firing > 0 },
      { label: "已写入样本", value: data.ingest.samples, foot: `${data.ingest.rejected} 条被拒绝` },
      { label: "压缩比", value: `${storage.compression_ratio}x`, foot: `${storage.blocks} 个 block` },
      { label: "通知队列", value: data.notifications.queued, foot: `${data.notifications.delivered} 已投递` },
    ];
    el("overview-cards").innerHTML = cards
      .map(
        (c) => `<div class="metric-card${c.alert ? " alert" : ""}">
          <div class="label">${c.label}</div>
          <div class="value">${c.value}</div>
          <div class="foot">${c.foot}</div>
        </div>`
      )
      .join("");

    const kv = [
      ["head 样本", storage.head_samples],
      ["block 数", storage.blocks],
      ["block 内样本", storage.block_samples],
      ["下采样行", storage.rollup_rows],
      ["原始字节", storage.raw_bytes],
      ["压缩后字节", storage.payload_bytes],
      ["查询总数", stats.counters.query_total || 0],
      ["封存次数", stats.counters.compaction_runs_total || 0],
    ];
    el("storage-stats").innerHTML = kv
      .map(([k, v]) => `<div class="k">${k}</div><div class="v">${v}</div>`)
      .join("");

    const events = data.recent_events || [];
    el("recent-events").innerHTML = events.length
      ? events
          .map(
            (e) => `<div class="event">
              <span class="t">${fmtTime(e.at)}</span>
              <span class="type">${e.type}</span>
              <span>${e.rule_name || "规则 " + e.rule_id} <span class="hint">${e.detail || ""}</span></span>
            </div>`
          )
          .join("")
      : `<p class="hint">还没有告警事件。点击下方“灌入演示数据”可以看到完整链路。</p>`;
  }

  // ------------------------------------------------------------------ explore
  function renderChart(seriesList) {
    const node = el("chart");
    if (!seriesList.length) {
      node.innerHTML = `<p class="hint">查询没有返回序列。</p>`;
      return;
    }
    const W = 900;
    const H = 300;
    const P = { l: 54, r: 18, t: 14, b: 30 };
    let xMin = Infinity, xMax = -Infinity, yMin = Infinity, yMax = -Infinity;
    seriesList.forEach((s) =>
      s.points.forEach(([t, v]) => {
        xMin = Math.min(xMin, t);
        xMax = Math.max(xMax, t);
        yMin = Math.min(yMin, v);
        yMax = Math.max(yMax, v);
      })
    );
    if (!Number.isFinite(xMin)) return;
    if (xMin === xMax) xMax = xMin + 1;
    if (yMin === yMax) { yMin -= 1; yMax += 1; }
    const pad = (yMax - yMin) * 0.12;
    yMin -= pad;
    yMax += pad;

    const sx = (t) => P.l + ((t - xMin) / (xMax - xMin)) * (W - P.l - P.r);
    const sy = (v) => H - P.b - ((v - yMin) / (yMax - yMin)) * (H - P.t - P.b);
    const colors = ["#2f6fed", "#d64545", "#1f8a58", "#b8860b", "#7b4ed8", "#0f8b8d", "#c2410c"];

    let grid = "";
    for (let i = 0; i <= 4; i++) {
      const value = yMin + ((yMax - yMin) * i) / 4;
      const y = sy(value);
      grid += `<line x1="${P.l}" y1="${y}" x2="${W - P.r}" y2="${y}" stroke="#e6ebf3" stroke-width="1" />`;
      grid += `<text x="${P.l - 8}" y="${y + 4}" text-anchor="end" font-size="10" fill="#8a94a6">${fmtNum(value)}</text>`;
    }
    for (let i = 0; i <= 4; i++) {
      const t = xMin + ((xMax - xMin) * i) / 4;
      const x = sx(t);
      grid += `<text x="${x}" y="${H - 8}" text-anchor="middle" font-size="10" fill="#8a94a6">${fmtTime(t, false)}</text>`;
    }

    const lines = seriesList
      .slice(0, 8)
      .map((s, index) => {
        const color = colors[index % colors.length];
        const points = s.points.map(([t, v]) => `${sx(t).toFixed(1)},${sy(v).toFixed(1)}`).join(" ");
        const last = s.points[s.points.length - 1];
        const dot = last ? `<circle cx="${sx(last[0])}" cy="${sy(last[1])}" r="2.6" fill="${color}" />` : "";
        return `<polyline fill="none" stroke="${color}" stroke-width="1.8" points="${points}" />${dot}`;
      })
      .join("");

    const legend = seriesList
      .slice(0, 8)
      .map((s, index) => {
        const last = s.points[s.points.length - 1];
        const color = colors[index % colors.length];
        return `<span><span class="dot" style="background:${color}"></span>${labelText(s.labels)} = ${
          last ? fmtNum(last[1]) : "-"
        }</span>`;
      })
      .join("");

    node.innerHTML = `<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="xMidYMid meet">
      ${grid}${lines}
    </svg><div class="legend">${legend}</div>`;
  }

  async function runQuery() {
    const expr = el("query-input").value.trim();
    if (!expr) return toast("请输入表达式", true);
    const range = Number(el("query-range").value);
    const step = Number(el("query-step").value);
    const end = Date.now();
    const start = end - range;
    const button = el("btn-query");
    button.disabled = true;
    try {
      const data = await api(
        `/query_range?query=${encodeURIComponent(expr)}&start=${start}&end=${end}&step=${step}`
      );
      state.lastQuery = data;
      renderChart(data.series);
      el("query-meta").textContent = `${data.series.length} 条序列 · ${data.stats.steps} 个采样点 · 选择器扫描 ${data.stats.selector_rows} 条序列`;
      const rows = data.series.map((s) => {
        const last = s.points[s.points.length - 1];
        const first = s.points[0];
        return `<tr><td class="mono">${labelText(s.labels)}</td>
          <td class="num">${fmtNum(first ? first[1] : null)}</td>
          <td class="num">${fmtNum(last ? last[1] : null)}</td>
          <td class="num">${last ? fmtTime(last[0]) : "-"}</td></tr>`;
      });
      table(el("query-table"), ["序列", "首值", "末值", "最新时间"], rows);
    } catch (err) {
      el("chart").innerHTML = `<p class="hint">${err.message}</p>`;
      toast(err.message, true);
    } finally {
      button.disabled = false;
    }
  }

  // -------------------------------------------------------------------- rules
  async function loadRules() {
    const data = await api("/rules");
    const rows = data.rules.map((rule) => {
      const status = rule.firing
        ? '<span class="badge firing">firing</span>'
        : rule.pending
        ? '<span class="badge pending">pending</span>'
        : '<span class="badge resolved">idle</span>';
      return `<tr>
        <td>${rule.name}<div class="hint">${rule.group} · v${rule.version}</div></td>
        <td class="mono" style="max-width:340px;word-break:break-all">${rule.expression}</td>
        <td><span class="badge ${rule.severity}">${rule.severity}</span></td>
        <td class="num">${rule.for_ms ? fmtDuration(rule.for_ms) : "立即"}</td>
        <td>${status}${rule.last_error ? `<div class="hint" style="color:var(--danger)">${rule.last_error}</div>` : ""}</td>
        <td>
          <button class="small ghost" data-dryrun="${rule.id}">试算</button>
          <button class="small ghost" data-toggle="${rule.id}" data-enabled="${rule.enabled}">${rule.enabled ? "停用" : "启用"}</button>
          <button class="small danger" data-delete="${rule.id}">删除</button>
        </td>
      </tr>`;
    });
    table(el("rules-table"), ["名称", "表达式", "级别", "持续时间", "状态", "操作"], rows);

    el("rules-table").querySelectorAll("[data-delete]").forEach((btn) =>
      btn.addEventListener("click", async () => {
        if (!confirm("确认删除该规则？历史告警会保留。")) return;
        try {
          await api(`/rules/${btn.dataset.delete}`, { method: "DELETE" });
          toast("规则已删除");
          loadRules();
        } catch (err) {
          toast(err.message, true);
        }
      })
    );
    el("rules-table").querySelectorAll("[data-toggle]").forEach((btn) =>
      btn.addEventListener("click", async () => {
        try {
          await api(`/rules/${btn.dataset.toggle}`, {
            method: "PUT",
            body: JSON.stringify({ enabled: btn.dataset.enabled !== "true" }),
          });
          loadRules();
        } catch (err) {
          toast(err.message, true);
        }
      })
    );
    el("rules-table").querySelectorAll("[data-dryrun]").forEach((btn) =>
      btn.addEventListener("click", async () => {
        try {
          const result = await api(`/rules/${btn.dataset.dryrun}/dryrun`, { method: "POST" });
          el("rule-preview").textContent = JSON.stringify(result, null, 2);
        } catch (err) {
          toast(err.message, true);
        }
      })
    );
  }

  async function createRule() {
    const payload = {
      name: el("rule-name").value.trim(),
      expression: el("rule-expr").value.trim(),
      severity: el("rule-severity").value,
      group: el("rule-group").value || "default",
      summary: el("rule-summary").value,
      for_ms: Number(el("rule-for").value) * 1000,
      enabled: true,
    };
    try {
      await api("/rules", { method: "POST", body: JSON.stringify(payload) });
      toast("规则已创建");
      el("rule-name").value = "";
      el("rule-expr").value = "";
      loadRules();
    } catch (err) {
      toast(err.message, true);
    }
  }

  async function previewRule() {
    try {
      const result = await api("/rules/preview", {
        method: "POST",
        body: JSON.stringify({ expression: el("rule-expr").value.trim() }),
      });
      el("rule-preview").textContent = JSON.stringify(result, null, 2);
    } catch (err) {
      el("rule-preview").textContent = err.message;
    }
  }

  // ------------------------------------------------------------------- alerts
  async function loadAlerts() {
    const filter = el("alert-filter").value;
    const data = await api(`/alerts${filter ? `?state=${filter}` : ""}`);
    state.alerts = data.alerts;
    const rows = data.alerts.map((alert) => `
      <tr>
        <td><span class="badge ${alert.state}">${alert.state}</span></td>
        <td>${alert.rule_name || alert.rule_id}</td>
        <td class="mono" style="max-width:320px;word-break:break-all">${labelText(alert.labels)}</td>
        <td class="num">${fmtNum(alert.value)}</td>
        <td class="num">${fmtDuration(alert.duration_ms)}</td>
        <td class="num">${alert.fired_at ? fmtTime(alert.fired_at) : "-"}</td>
        <td>
          <button class="small ghost" data-timeline="${alert.id}">时间线</button>
          ${alert.state === "firing" && !alert.ack_at ? `<button class="small" data-ack="${alert.id}">认领</button>` : ""}
        </td>
      </tr>`);
    table(el("alerts-table"), ["状态", "规则", "标签", "值", "持续", "触发时间", "操作"], rows);

    el("alerts-table").querySelectorAll("[data-ack]").forEach((btn) =>
      btn.addEventListener("click", async () => {
        try {
          await api(`/alerts/${btn.dataset.ack}/ack`, { method: "POST" });
          toast("已认领");
          loadAlerts();
        } catch (err) {
          toast(err.message, true);
        }
      })
    );
    el("alerts-table").querySelectorAll("[data-timeline]").forEach((btn) =>
      btn.addEventListener("click", () => showTimeline(Number(btn.dataset.timeline)))
    );
  }

  async function showTimeline(alertId) {
    try {
      const data = await api(`/alerts/${alertId}`);
      const items = data.events
        .map(
          (e) => `<div class="event"><span class="t">${fmtTime(e.at)}</span>
            <span class="type"><span class="badge ${e.type}">${e.type}</span></span>
            <span>${e.detail || ""}</span></div>`
        )
        .join("");
      el("alert-timeline").innerHTML = `
        <p class="mono hint">${labelText(data.alert.labels)}</p>
        ${items}`;
    } catch (err) {
      toast(err.message, true);
    }
  }

  // ----------------------------------------------------------------- silences
  async function loadSilences() {
    const data = await api("/silences");
    const rows = data.silences.map(
      (s) => `<tr>
        <td class="mono">${s.matchers.join(", ")}</td>
        <td class="num">${fmtTime(s.starts_at)}</td>
        <td class="num">${fmtTime(s.ends_at)}</td>
        <td>${s.active ? '<span class="badge firing">生效中</span>' : '<span class="badge resolved">未生效</span>'}</td>
        <td>${s.comment || "-"}<div class="hint">${s.created_by}</div></td>
        <td><button class="small danger" data-del="${s.id}">删除</button></td>
      </tr>`
    );
    table(el("silences-table"), ["匹配器", "开始", "结束", "状态", "说明", "操作"], rows);
    el("silences-table").querySelectorAll("[data-del]").forEach((btn) =>
      btn.addEventListener("click", async () => {
        try {
          await api(`/silences/${btn.dataset.del}`, { method: "DELETE" });
          loadSilences();
        } catch (err) {
          toast(err.message, true);
        }
      })
    );
  }

  async function createSilence() {
    const now = Date.now();
    const minutes = Number(el("silence-minutes").value) || 30;
    try {
      await api("/silences", {
        method: "POST",
        body: JSON.stringify({
          matchers: [{ name: el("silence-name").value.trim(), op: "=", value: el("silence-value").value.trim() }],
          starts_at: now,
          ends_at: now + minutes * 60000,
          comment: el("silence-comment").value,
        }),
      });
      toast("静默已创建");
      loadSilences();
    } catch (err) {
      toast(err.message, true);
    }
  }

  // ----------------------------------------------------------------- channels
  async function loadChannels() {
    const data = await api("/channels");
    const rows = data.channels.map(
      (c) => `<tr>
        <td>${c.name}</td>
        <td><span class="badge info">${c.kind}</span></td>
        <td class="mono" style="max-width:300px;word-break:break-all">${c.url || "-"}</td>
        <td class="num">${c.max_attempts}</td>
        <td>${c.enabled ? '<span class="badge resolved">启用</span>' : '<span class="badge pending">停用</span>'}</td>
        <td>
          <button class="small ghost" data-test="${c.id}">测试</button>
          <button class="small ghost" data-toggle="${c.id}" data-enabled="${c.enabled}">${c.enabled ? "停用" : "启用"}</button>
        </td>
      </tr>`
    );
    table(el("channels-table"), ["名称", "类型", "URL", "最大重试", "状态", "操作"], rows);
    el("channels-table").querySelectorAll("[data-test]").forEach((btn) =>
      btn.addEventListener("click", async () => {
        try {
          const result = await api(`/channels/${btn.dataset.test}/test`, { method: "POST" });
          toast(result.ok ? "测试通知已发送" : `发送失败: ${result.error}`, !result.ok);
        } catch (err) {
          toast(err.message, true);
        }
      })
    );
    el("channels-table").querySelectorAll("[data-toggle]").forEach((btn) =>
      btn.addEventListener("click", async () => {
        try {
          await api(`/channels/${btn.dataset.toggle}?enabled=${btn.dataset.enabled !== "true"}`, {
            method: "PATCH",
          });
          loadChannels();
        } catch (err) {
          toast(err.message, true);
        }
      })
    );
  }

  async function createChannel() {
    try {
      await api("/channels", {
        method: "POST",
        body: JSON.stringify({
          name: el("channel-name").value.trim(),
          kind: el("channel-kind").value,
          url: el("channel-url").value.trim(),
        }),
      });
      toast("通道已创建");
      loadChannels();
    } catch (err) {
      toast(err.message, true);
    }
  }

  // ------------------------------------------------------------ notifications
  async function loadNotifications() {
    const data = await api("/notifications");
    const stats = data.stats;
    const cards = [
      ["queued", stats.queued, "待投递"],
      ["delivered", stats.delivered, "已投递"],
      ["dead", stats.dead, "死信"],
      ["suppressed", stats.suppressed, "被静默"],
    ];
    el("notify-cards").innerHTML = cards
      .map(
        ([key, value, label]) => `<div class="metric-card">
          <div class="label">${label}</div><div class="value">${value}</div>
          <div class="foot">${key}</div></div>`
      )
      .join("");

    const rows = data.notifications.map(
      (n) => `<tr>
        <td class="num">${n.id}</td>
        <td><span class="badge ${n.status}">${n.status}</span></td>
        <td>${n.state}</td>
        <td class="num">${n.attempts}</td>
        <td class="num">${fmtTime(n.next_attempt_at)}</td>
        <td>${n.last_error || ""}${n.suppressed ? `<div class="hint">${n.suppressed}</div>` : ""}</td>
        <td>${n.status === "dead" ? `<button class="small ghost" data-replay="${n.id}">重放</button>` : ""}</td>
      </tr>`
    );
    table(el("notifications-table"), ["ID", "状态", "迁移", "尝试", "下次重试", "错误", "操作"], rows);
    el("notifications-table").querySelectorAll("[data-replay]").forEach((btn) =>
      btn.addEventListener("click", async () => {
        try {
          await api(`/notifications/${btn.dataset.replay}/replay`, { method: "POST" });
          toast("已重新入队");
          loadNotifications();
        } catch (err) {
          toast(err.message, true);
        }
      })
    );

    const deliveries = data.recent_demo_deliveries.map(
      (d) => `<tr>
        <td class="num">${d.id}</td>
        <td class="num">${d.channel_id}</td>
        <td>${d.payload.rule ? d.payload.rule.name : "-"}</td>
        <td><span class="badge ${d.payload.status === "firing" ? "firing" : "resolved"}">${d.payload.status}</span></td>
        <td class="num">${fmtTime(d.received_at)}</td>
      </tr>`
    );
    table(el("deliveries-table"), ["ID", "通道", "规则", "状态", "接收时间"], deliveries);
  }

  // -------------------------------------------------------------------- audit
  async function loadAudit() {
    const data = await api("/audit?limit=200");
    const rows = data.audit.map(
      (a) => `<tr>
        <td class="num">${fmtTime(a.at)}</td>
        <td>${a.actor}<div class="hint">${a.role}</div></td>
        <td class="mono">${a.action}</td>
        <td class="mono">${a.target}</td>
        <td class="mono" style="max-width:420px;word-break:break-all">${JSON.stringify(a.detail)}</td>
      </tr>`
    );
    table(el("audit-table"), ["时间", "操作者", "动作", "对象", "详情"], rows);
  }

  // -------------------------------------------------------------------- wiring
  function bind() {
    el("token").value = state.token;
    el("save-token").addEventListener("click", () => {
      state.token = el("token").value.trim();
      localStorage.setItem("vigil-token", state.token);
      checkIdentity().then(() => loadTab(state.tab));
      toast("令牌已保存");
    });

    document.querySelectorAll("#tabs button").forEach((btn) =>
      btn.addEventListener("click", () => switchTab(btn.dataset.tab))
    );

    el("btn-query").addEventListener("click", () => runQuery().catch((e) => toast(e.message, true)));
    el("query-input").addEventListener("keydown", (e) => {
      if (e.key === "Enter") runQuery().catch((err) => toast(err.message, true));
    });

    el("btn-rule-create").addEventListener("click", createRule);
    el("btn-rule-preview").addEventListener("click", previewRule);
    el("btn-silence").addEventListener("click", createSilence);
    el("btn-channel").addEventListener("click", createChannel);
    el("alert-filter").addEventListener("change", () => loadAlerts().catch((e) => toast(e.message, true)));

    el("btn-evaluate").addEventListener("click", async () => {
      try {
        const result = await api("/admin/evaluate", { method: "POST" });
        toast(`已评估 ${result.evaluations.length} 条规则`);
        loadOverview();
      } catch (err) {
        toast(err.message, true);
      }
    });
    el("btn-compact").addEventListener("click", async () => {
      try {
        const result = await api("/admin/compact", { method: "POST" });
        toast(`封存 ${result.sealed_blocks ?? 0} 个 block，压缩比 ${result.compression_ratio ?? 1}x`);
        loadOverview();
      } catch (err) {
        toast(err.message, true);
      }
    });
    el("btn-bootstrap").addEventListener("click", async () => {
      try {
        const result = await api("/admin/bootstrap", { method: "POST" });
        toast(`已写入 ${result.ingested_samples} 条样本，规则 ${result.rules_created.length} 条`);
        loadOverview();
      } catch (err) {
        toast(err.message, true);
      }
    });
  }

  bind();
  const initial = (location.hash || "#overview").slice(1);
  checkIdentity().then(() => switchTab(initial, false));
})();
