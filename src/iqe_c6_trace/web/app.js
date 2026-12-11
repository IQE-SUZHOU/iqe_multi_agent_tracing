const state = {
  taskId: "",
  timeline: null,
  recent: [],
  events: [],
  refreshTimer: null,
};

const $ = (id) => document.getElementById(id);
const token = () => $("api-token").value.trim();
const apiHeaders = () => (token() ? { Authorization: `Bearer ${token()}` } : {});

function setNotice(message = "") {
  $("notice").textContent = message;
}

function escapeHtml(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#039;");
}

function formatTime(value) {
  if (!value) return "—";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : date.toLocaleString("zh-CN", { hour12: false });
}

function statusClass(status) {
  const value = String(status || "").toLowerCase();
  if (["ok", "success", "completed"].includes(value)) return "ok";
  if (["failed", "error", "closed", "expired", "timeout"].includes(value)) return "failed";
  if (["running", "dispatched"].includes(value)) return "running";
  return "";
}

function prettyStatus(status) {
  const labels = { ok: "完成", completed: "完成", success: "完成", failed: "失败", error: "错误", running: "执行中", dispatched: "已派发", timeout: "超时", closed: "已关闭" };
  return labels[String(status || "").toLowerCase()] || status || "未知";
}

async function request(path) {
  const response = await fetch(path, { headers: apiHeaders() });
  let body = null;
  try { body = await response.json(); } catch (_) { /* response may have no JSON body */ }
  if (response.status === 401) throw new Error("需要访问令牌：请在上方填写后重试");
  if (!response.ok) throw new Error(body?.detail || `请求失败（${response.status}）`);
  return body;
}

function renderRecent(items = state.recent) {
  const list = $("recent-tasks");
  $("task-count").textContent = items.length;
  if (!items.length) {
    list.innerHTML = '<div class="recent-empty">暂无可展示任务</div>';
    return;
  }
  list.innerHTML = items.map((item) => {
    const active = item.task_id === state.taskId ? " active" : "";
    const cls = statusClass(item.status);
    return `<button class="recent-item${active}" type="button" data-task-id="${escapeHtml(item.task_id)}">
      <span class="recent-id">${escapeHtml(item.task_id)}</span>
      <span class="recent-meta"><i class="status-dot ${cls}"></i>${escapeHtml(prettyStatus(item.status))} · ${item.steps} 步 · ${escapeHtml(formatTime(item.updated_at))}</span>
    </button>`;
  }).join("");
  list.querySelectorAll("[data-task-id]").forEach((button) => button.addEventListener("click", () => loadTask(button.dataset.taskId)));
}

async function loadRecent() {
  const query = $("recent-filter").value.trim();
  const data = await request(`/api/v1/tasks?limit=40${query ? `&q=${encodeURIComponent(query)}` : ""}`);
  state.recent = data.items || [];
  renderRecent();
}

function renderSummary(data) {
  $("trace-task-id").textContent = data.task_id;
  $("trace-status").className = `status-chip ${statusClass(data.timeline?.at(-1)?.status)}`;
  $("trace-status").textContent = prettyStatus(data.timeline?.at(-1)?.status);
  $("summary-steps").textContent = data.steps ?? 0;
  $("summary-subtasks").textContent = Math.max(0, (data.task_ids?.length ?? 1) - 1) + (data.subtasks?.filter((item) => item.sub_task_id).length ?? 0);
  $("summary-start").textContent = formatTime(data.first_ts);
  $("summary-end").textContent = formatTime(data.last_ts);
}

function renderTimeline(items = []) {
  const timeline = $("timeline");
  if (!items.length) {
    timeline.innerHTML = '<div class="recent-empty">当前任务还没有步骤摘要</div>';
    return;
  }
  timeline.innerHTML = items.map((step, index) => {
    const cls = statusClass(step.status);
    const title = step.action || step.stage || "未命名步骤";
    const detail = [step.task_id !== state.taskId && step.task_id, step.stage, step.step_id && `step ${step.step_id}`, `attempt ${step.attempt ?? "—"}`, step.duration_ms != null && `${step.duration_ms} ms`].filter(Boolean).join(" · ");
    const hasStep = step.step_id && step.attempt != null;
    return `<article class="step-row ${cls}">
      <i class="step-marker"></i>
      <span class="step-seq">${step.dispatch_seq ?? index + 1}</span>
      <div class="step-main"><div class="step-name"><strong>${escapeHtml(title)}</strong><span class="step-key">${escapeHtml(step.step_id || "—")}</span></div><div class="step-meta">${escapeHtml(detail)} · ${escapeHtml(prettyStatus(step.status))}</div></div>
      <button class="step-action" type="button" data-task-id="${escapeHtml(step.task_id || state.taskId)}" data-step-id="${escapeHtml(step.step_id || "")}" data-attempt="${step.attempt ?? ""}" ${hasStep ? "" : "disabled"}>查看 Agent 明细</button>
    </article>`;
  }).join("");
  timeline.querySelectorAll("[data-step-id]").forEach((button) => button.addEventListener("click", () => loadEvents(button.dataset.taskId, button.dataset.stepId, button.dataset.attempt)));
}

async function loadTask(taskId) {
  const cleanId = String(taskId || "").trim();
  if (!cleanId) { setNotice("请输入任务 ID"); return; }
  state.taskId = cleanId;
  $("task-id").value = cleanId;
  setNotice("正在读取链路…");
  try {
    const data = await request(`/api/v1/tasks/${encodeURIComponent(cleanId)}/timeline?limit=1000`);
    state.timeline = data;
    renderSummary(data);
    renderTimeline(data.timeline || []);
    $("empty-state").classList.add("hidden");
    $("trace-view").classList.remove("hidden");
    renderRecent();
    setNotice("");
    await loadRecent();
  } catch (error) {
    setNotice(error.message);
    if (!state.timeline) { $("empty-state").classList.remove("hidden"); $("trace-view").classList.add("hidden"); }
  }
}

async function loadEvents(taskId, stepId, attempt) {
  if (!taskId || !stepId || !attempt) return;
  setNotice("正在读取 Agent 明细…");
  try {
    const data = await request(`/api/v1/tasks/${encodeURIComponent(taskId)}/steps/${encodeURIComponent(stepId)}/${attempt}/agent?limit=2000`);
    state.events = data.events || [];
    $("event-title").textContent = `${stepId} · attempt ${attempt}`;
    const target = $("agent-events");
    target.innerHTML = state.events.length ? state.events.map((event) => {
      const attrs = event.attrs || {};
      const tool = attrs["gen_ai.tool.name"] || attrs["gen_ai.tool.call.id"];
      const summary = event.summary || tool || attrs.output_keys?.join(", ") || "该事件没有摘要";
      return `<article class="agent-event"><div class="event-seq">#${event.agent_seq ?? "—"}</div><div class="event-kind">${escapeHtml(event.kind)}<span class="event-source">${escapeHtml(event.source)} · ${escapeHtml(formatTime(event.ts_agent || event.ts_ingest))}</span></div><div class="event-detail"><p class="event-summary">${escapeHtml(summary)}</p><code>${escapeHtml(event.status || "")}${event.duration_ms != null ? ` · ${event.duration_ms} ms` : ""}</code>${event.content_ref ? `<button class="event-ref" type="button" data-content-id="${escapeHtml(event.content_ref)}">查看正文 · content: ${escapeHtml(event.content_ref)}</button>` : ""}</div></article>`;
    }).join("") : '<div class="recent-empty">当前步骤还没有 Agent 明细</div>';
    $("event-panel").classList.remove("hidden");
    setNotice("");
  } catch (error) { setNotice(error.message); }
}

async function requestText(path) {
  const response = await fetch(path, { headers: apiHeaders() });
  if (response.status === 401) throw new Error("需要访问令牌：请在上方填写后重试");
  if (!response.ok) {
    let detail = `请求失败（${response.status}）`;
    try { detail = (await response.json())?.detail || detail; } catch (_) { /* non-JSON error body */ }
    throw new Error(detail);
  }
  return response.text();
}

async function showContent(contentId) {
  $("content-title").textContent = contentId;
  $("content-body").textContent = "正在读取正文…";
  $("content-modal").classList.remove("hidden");
  try {
    const raw = await requestText(`/api/v1/content/${encodeURIComponent(contentId)}`);
    let text = raw;
    try { text = JSON.stringify(JSON.parse(raw), null, 2); } catch (_) { /* plain text body */ }
    const limit = 200000;
    $("content-body").textContent = text.length > limit
      ? `${text.slice(0, limit)}\n\n…（已截断，正文共 ${text.length} 字符）`
      : text;
  } catch (error) {
    $("content-body").textContent = `读取失败：${error.message}`;
  }
}

function closeContent() {
  $("content-modal").classList.add("hidden");
}

function configureAutoRefresh() {
  clearInterval(state.refreshTimer);
  state.refreshTimer = $("auto-refresh").checked ? setInterval(async () => {
    try { await loadRecent(); if (state.taskId) await loadTask(state.taskId); } catch (error) { setNotice(error.message); }
  }, 5000) : null;
}

$("load-task").addEventListener("click", () => loadTask($("task-id").value));
$("task-id").addEventListener("keydown", (event) => { if (event.key === "Enter") loadTask($("task-id").value); });
$("refresh-button").addEventListener("click", async () => { try { await loadRecent(); if (state.taskId) await loadTask(state.taskId); } catch (error) { setNotice(error.message); } });
$("recent-filter").addEventListener("input", async () => { try { await loadRecent(); } catch (error) { setNotice(error.message); } });
$("api-token").addEventListener("change", () => loadRecent().catch((error) => setNotice(error.message)));
$("auto-refresh").addEventListener("change", configureAutoRefresh);
$("close-events").addEventListener("click", () => $("event-panel").classList.add("hidden"));
$("agent-events").addEventListener("click", (event) => {
  const button = event.target.closest("[data-content-id]");
  if (button) showContent(button.dataset.contentId);
});
$("close-content").addEventListener("click", closeContent);
$("content-modal").addEventListener("click", (event) => { if (event.target === $("content-modal")) closeContent(); });
document.addEventListener("keydown", (event) => { if (event.key === "Escape") closeContent(); });

loadRecent().catch((error) => setNotice(error.message));

