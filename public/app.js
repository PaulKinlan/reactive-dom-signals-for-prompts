import { COMPUTE_ORDER, SignalDagScheduler } from "/lib/signal-dag.js";
import { highlightElement } from "/lib/syntax-highlight.js";

const topicSurface = /** @type {HTMLDivElement} */ (document.getElementById("topic-surface"));
const audienceSelect = /** @type {HTMLSelectElement} */ (document.getElementById("audience-select"));
const constraintsSelect = /** @type {HTMLSelectElement} */ (document.getElementById("constraints-select"));
const chunkDelaySelect = /** @type {HTMLSelectElement} */ (document.getElementById("chunk-delay-select"));
const mutationBadge = /** @type {HTMLSpanElement} */ (document.getElementById("mutation-badge"));

const metricAborted = /** @type {HTMLOutputElement} */ (document.getElementById("metric-aborted"));
const metricCacheHits = /** @type {HTMLOutputElement} */ (document.getElementById("metric-cache-hits"));
const metricEdgeRequests = /** @type {HTMLOutputElement} */ (document.getElementById("metric-edge-requests"));
const metricCacheWave = /** @type {HTMLOutputElement} */ (document.getElementById("metric-cache-wave"));

const wireLog = /** @type {HTMLOListElement} */ (document.getElementById("wire-log"));
const wireEndpoint = /** @type {HTMLSpanElement} */ (document.getElementById("wire-endpoint"));
const cacheInspectorJson = /** @type {HTMLElement} */ (document.getElementById("cache-inspector-json"));
const planInspectorJson = /** @type {HTMLElement} */ (document.getElementById("plan-inspector-json"));

const btnTryBurst = /** @type {HTMLButtonElement} */ (document.getElementById("btn-try-burst"));
const btnTryAudience = /** @type {HTMLButtonElement} */ (document.getElementById("btn-try-audience"));
const btnTryDomEdit = /** @type {HTMLButtonElement} */ (document.getElementById("btn-try-dom-edit"));
const btnColdReset = /** @type {HTMLButtonElement} */ (document.getElementById("btn-cold-reset"));
const btnAbortAll = /** @type {HTMLButtonElement} */ (document.getElementById("btn-abort-all"));
const btnClearLog = /** @type {HTMLButtonElement} */ (document.getElementById("btn-clear-log"));

const BURST_TOPICS = [
  "Zero-copy ReadableStream abort propagation at the edge [rev 1]",
  "MutationObserver microtask coalescing for DOM prompts [rev 2]",
  "Deterministic structuredClone sibling caching in DAG pipelines [rev 3]",
];

const DIRECT_DOM_SAMPLES = [
  "Streaming prompt DAGs with AbortController cancellation on rapid keystrokes",
  "Edge-isolated compliance verification decoupled from live topic editing",
  "Incremental DOM invalidation for streaming prompt pipelines",
];

let domSampleCursor = 0;
let burstSeq = 0;

function readTopicText() {
  const raw = (topicSurface.textContent ?? "").replace(/\u00a0/g, " ").replace(/[\r\n]+/g, " ").trim();
  return raw || "(empty topic)";
}

function truncate(value, maxLen = 28) {
  if (value.length <= maxLen) return value;
  return `${value.slice(0, maxLen - 3)}...`;
}

function formatTime(iso) {
  return iso.slice(11, 23);
}

/**
 * Appends a structured row to the dark Execution Timeline using DOM APIs only (zero innerHTML).
 * @param {string} kind
 * @param {string} label
 * @param {number} generation
 * @param {string} message
 * @param {string} [iso]
 */
function appendWireLog(kind, label, generation, message, iso = new Date().toISOString()) {
  const item = document.createElement("li");
  item.className = "wire-entry";

  const timeSpan = document.createElement("span");
  timeSpan.className = "wire-time";
  timeSpan.textContent = formatTime(iso);

  const waveSpan = document.createElement("span");
  waveSpan.className = "wire-wave";
  waveSpan.textContent = `w#${generation}`;

  const tagSpan = document.createElement("span");
  tagSpan.className = "wire-tag";
  tagSpan.setAttribute("data-kind", kind);
  tagSpan.textContent = label;

  const msgSpan = document.createElement("span");
  msgSpan.className = "wire-msg";
  msgSpan.textContent = message;

  item.append(timeSpan, waveSpan, tagSpan, msgSpan);
  wireLog.prepend(item);

  while (wireLog.children.length > 80) {
    wireLog.removeChild(wireLog.lastElementChild);
  }
}

/**
 * Custom Edge executor reading NDJSON ReadableStream frames from /api/stream-step.
 * @param {"node-outline" | "node-compliance" | "node-final-draft"} nodeId
 * @param {{ nodeId: string, inputs: Record<string, string>, depHash: string, generation: number, onChunk: Function }} context
 * @param {AbortSignal} signal
 */
async function edgeStreamExecutor(nodeId, context, signal) {
  const chunkDelayMs = Number(chunkDelaySelect.value) || 90;
  const startedAt = performance.now();

  appendWireLog(
    "stream",
    "HTTP POST",
    context.generation,
    `/api/stream-step -> ${nodeId} (#${context.depHash.slice(0, 8)}, delay=${chunkDelayMs}ms)`
  );

  const response = await fetch("/api/stream-step", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      nodeId,
      inputs: context.inputs,
      depHash: context.depHash,
      generation: context.generation,
      chunkDelayMs,
    }),
    signal,
  });

  wireEndpoint.textContent = `POST /api/stream-step · ${response.status} · ${response.headers.get("content-type") ?? "ndjson"} · node=${nodeId}`;

  if (!response.ok || !response.body) {
    throw new Error(`HTTP ${response.status} from /api/stream-step`);
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  let fullText = "";
  let chunkCount = 0;

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      let newlineIdx = buffer.indexOf("\n");
      while (newlineIdx !== -1) {
        const line = buffer.slice(0, newlineIdx).trim();
        buffer = buffer.slice(newlineIdx + 1);
        if (line) {
          const frame = JSON.parse(line);
          const delta = String(frame.delta ?? "");
          fullText += delta;
          chunkCount += 1;
          context.onChunk(delta, {
            seq: Number(frame.seq ?? chunkCount),
            total: Number(frame.total ?? 8),
            elapsedMs: Math.round(performance.now() - startedAt),
          });
        }
        newlineIdx = buffer.indexOf("\n");
      }
    }
    const tail = buffer.trim();
    if (tail) {
      const frame = JSON.parse(tail);
      const delta = String(frame.delta ?? "");
      fullText += delta;
      chunkCount += 1;
      context.onChunk(delta, {
        seq: Number(frame.seq ?? chunkCount),
        total: Number(frame.total ?? 8),
        elapsedMs: Math.round(performance.now() - startedAt),
      });
    }
  } finally {
    reader.releaseLock();
  }

  return { text: fullText, chunkCount };
}

function renderSnapshot(snapshot) {
  metricAborted.textContent = String(snapshot.metrics.abortedCount);
  metricCacheHits.textContent = String(snapshot.metrics.cacheHits);
  metricEdgeRequests.textContent = String(snapshot.metrics.edgeRequests);
  metricCacheWave.textContent = `${snapshot.metrics.cacheSize} / #${snapshot.metrics.generation}`;

  const svgTopic = document.getElementById("svg-val-topic");
  const svgAudience = document.getElementById("svg-val-audience");
  const svgConstraints = document.getElementById("svg-val-constraints");
  if (svgTopic) svgTopic.textContent = truncate(snapshot.signals.topic, 26);
  if (svgAudience) svgAudience.textContent = truncate(snapshot.signals.audience, 26);
  if (svgConstraints) svgConstraints.textContent = truncate(snapshot.signals.constraints, 26);

  for (const nodeId of COMPUTE_ORDER) {
    const state = snapshot.nodeStates[nodeId];
    const svgGroup = document.getElementById(`svg-node-${nodeId}`);
    const svgStatus = document.getElementById(`svg-status-${nodeId}`);
    const svgHash = document.getElementById(`svg-hash-${nodeId}`);
    const card = document.getElementById(`card-${nodeId}`);
    const pill = document.getElementById(`pill-${nodeId}`);
    const meta = document.getElementById(`meta-${nodeId}`);
    const hashEl = document.getElementById(`hash-${nodeId}`);
    const outEl = document.getElementById(`out-${nodeId}`);

    if (svgGroup) svgGroup.setAttribute("data-state", state.status);
    if (svgStatus) svgStatus.textContent = `status: ${state.status} (${state.chunkCount}/${state.totalChunks})`;
    if (svgHash) svgHash.textContent = `hash: #${state.depHash ? state.depHash.slice(0, 8) : "--------"}`;
    if (card) card.setAttribute("data-state", state.status);
    if (pill) {
      pill.setAttribute("data-state", state.status);
      pill.textContent = state.status;
    }
    if (meta) {
      meta.textContent = `${state.chunkCount}/${state.totalChunks} chunks · ${state.durationMs} ms`;
    }
    if (hashEl) {
      hashEl.textContent = `#${state.depHash ? state.depHash.slice(0, 8) : "--------"}`;
    }
    if (outEl) {
      if (state.status === "aborted") {
        outEl.textContent = state.partialText
          ? `${state.partialText}\n[aborted: superseded before completion]`
          : "[aborted: superseded before first chunk]";
      } else if (state.error) {
        outEl.textContent = `[error] ${state.error}`;
      } else {
        outEl.textContent = state.partialText || state.output || "Waiting for upstream dependencies...";
      }
    }
  }

  const outlineState = snapshot.nodeStates["node-outline"].status;
  const complianceState = snapshot.nodeStates["node-compliance"].status;
  const finalState = snapshot.nodeStates["node-final-draft"].status;

  document.getElementById("edge-topic-outline")?.setAttribute("data-state", outlineState);
  document.getElementById("edge-audience-outline")?.setAttribute("data-state", outlineState);
  document.getElementById("edge-constraints-compliance")?.setAttribute("data-state", complianceState);
  document.getElementById("edge-outline-final")?.setAttribute("data-state", finalState);
  document.getElementById("edge-compliance-final")?.setAttribute("data-state", finalState);

  highlightElement(cacheInspectorJson, JSON.stringify(snapshot.cacheEntries, null, 2), "json");
  highlightElement(planInspectorJson, JSON.stringify(snapshot.lastPlan ?? {}, null, 2), "json");
}

const scheduler = new SignalDagScheduler({
  initialSignals: {
    topic: readTopicText(),
    audience: audienceSelect.value,
    constraints: constraintsSelect.value,
  },
  executor: edgeStreamExecutor,
  onEvent(event) {
    if (event.type === "signal-changed") {
      appendWireLog(
        "mutation",
        "SIGNAL",
        event.generation,
        `Changed "${event.changedKey}" -> planning topological recompute`,
        event.timestamp
      );
    } else if (event.type === "plan-created" && event.plan) {
      const dirty = event.plan.dirtyNodes.join(", ") || "none";
      const preserved = event.plan.preservedNodes.join(", ") || "none";
      appendWireLog(
        "mutation",
        "PLAN",
        event.generation,
        `dirty=[${dirty}] preserved=[${preserved}] abortTargets=[${event.plan.abortTargets.join(", ") || "none"}]`,
        event.timestamp
      );
    } else if (event.type === "node-aborted") {
      appendWireLog(
        "abort",
        "ABORT",
        event.generation,
        `AbortController.abort("${event.reason}") on ${event.nodeId} (abortedCount=${event.metrics.abortedCount})`,
        event.timestamp
      );
    } else if (event.type === "node-cache-hit") {
      appendWireLog(
        "cache",
        "CACHE HIT",
        event.generation,
        `${event.nodeId} served via structuredClone (${event.reason}, #${String(event.depHash ?? "").slice(0, 8)})`,
        event.timestamp
      );
    } else if (event.type === "node-chunk") {
      if (event.seq === 1 || event.seq === event.total) {
        appendWireLog(
          "stream",
          `CHUNK ${event.seq}/${event.total}`,
          event.generation,
          `${event.nodeId} received delta (${String(event.chunkText ?? "").length} bytes)`,
          event.timestamp
        );
      }
    } else if (event.type === "node-completed") {
      appendWireLog(
        "complete",
        "DONE",
        event.generation,
        `${event.nodeId} completed in ${event.durationMs}ms (#${String(event.depHash ?? "").slice(0, 8)})`,
        event.timestamp
      );
    } else if (event.type === "node-error") {
      appendWireLog(
        "abort",
        "ERROR",
        event.generation,
        `${event.nodeId}: ${event.error}`,
        event.timestamp
      );
    } else if (event.type === "pipeline-settled") {
      appendWireLog(
        "complete",
        "SETTLED",
        event.generation,
        `Wave #${event.generation} settled (aborted=${event.metrics.abortedCount}, cacheHits=${event.metrics.cacheHits}, edgeRequests=${event.metrics.edgeRequests})`,
        event.timestamp
      );
    }

    renderSnapshot(scheduler.getSnapshot());
  },
});

const topicObserver = new MutationObserver((records) => {
  const firstType = records[0]?.type ?? "characterData";
  const nextTopic = readTopicText();
  mutationBadge.textContent = `MutationObserver: ${firstType} (${records.length})`;
  mutationBadge.classList.add("badge-active");
  window.setTimeout(() => mutationBadge.classList.remove("badge-active"), 500);
  void scheduler.updateSignal("topic", nextTopic);
});

topicObserver.observe(topicSurface, {
  characterData: true,
  childList: true,
  subtree: true,
});

topicSurface.addEventListener("keydown", (event) => {
  if (event.key === "Enter") {
    event.preventDefault();
  }
});

topicSurface.addEventListener("paste", (event) => {
  event.preventDefault();
  const text = event.clipboardData?.getData("text/plain")?.replace(/[\r\n]+/g, " ") ?? "";
  topicSurface.textContent = text;
});

audienceSelect.addEventListener("change", () => {
  void scheduler.updateSignal("audience", audienceSelect.value);
});

constraintsSelect.addEventListener("change", () => {
  void scheduler.updateSignal("constraints", constraintsSelect.value);
});

let burstTimers = [];
function clearBurstTimers() {
  for (const timer of burstTimers) {
    window.clearTimeout(timer);
  }
  burstTimers = [];
}

btnTryBurst.addEventListener("click", () => {
  clearBurstTimers();
  burstSeq += 1;
  const tag = `#b${burstSeq}`;
  BURST_TOPICS.forEach((baseTopic, idx) => {
    const timer = window.setTimeout(() => {
      topicSurface.textContent = `${baseTopic} ${tag}`;
    }, idx * 180);
    burstTimers.push(timer);
  });
});

btnTryAudience.addEventListener("click", () => {
  const nextIndex = (audienceSelect.selectedIndex + 1) % audienceSelect.options.length;
  audienceSelect.selectedIndex = nextIndex;
  audienceSelect.dispatchEvent(new Event("change"));
});

btnTryDomEdit.addEventListener("click", () => {
  clearBurstTimers();
  let nextText = DIRECT_DOM_SAMPLES[domSampleCursor % DIRECT_DOM_SAMPLES.length];
  domSampleCursor += 1;
  if (nextText === readTopicText()) {
    nextText = DIRECT_DOM_SAMPLES[domSampleCursor % DIRECT_DOM_SAMPLES.length];
    domSampleCursor += 1;
  }
  topicSurface.textContent = nextText;
  topicSurface.focus();
  const selection = window.getSelection();
  if (selection) {
    const range = document.createRange();
    range.selectNodeContents(topicSurface);
    range.collapse(false);
    selection.removeAllRanges();
    selection.addRange(range);
  }
});

btnAbortAll.addEventListener("click", () => {
  clearBurstTimers();
  scheduler.abortAll("manual-abort");
  renderSnapshot(scheduler.getSnapshot());
});

btnColdReset.addEventListener("click", () => {
  clearBurstTimers();
  scheduler.reset({ clearCache: true, resetCounters: true });
  renderSnapshot(scheduler.getSnapshot());
  void scheduler.runAll({ bypassCache: true });
});

btnClearLog.addEventListener("click", () => {
  while (wireLog.firstChild) {
    wireLog.removeChild(wireLog.firstChild);
  }
});

// Syntax-highlight static setup code blocks via pure DOM APIs (zero innerHTML).
for (const codeEl of document.querySelectorAll("code[data-lang]")) {
  if (codeEl instanceof HTMLElement && codeEl !== cacheInspectorJson && codeEl !== planInspectorJson) {
    highlightElement(codeEl);
  }
}

// Initial cold pipeline run on page load.
renderSnapshot(scheduler.getSnapshot());
void scheduler.runAll();
