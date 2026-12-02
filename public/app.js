import {
  COMPUTE_ORDER,
  DEFAULT_INVERTED_RACE_REVISIONS,
  SignalDagScheduler,
  createFetchStepExecutor,
  runAbortStorm,
  runNaiveVsControlledComparison,
} from "./lib/signal-dag.js";
import { highlightElement } from "./lib/syntax-highlight.js";

/**
 * Enables compact ?embed=1 mode and posts rAF-throttled document heights to the host frame.
 */
function initEmbedBridge() {
  let isFramed = false;
  try {
    isFramed = window.self !== window.top;
  } catch {
    isFramed = true;
  }
  const isEmbedded =
    new URLSearchParams(window.location.search).get("embed") === "1" || isFramed;
  if (!isEmbedded) return;

  document.documentElement.dataset.embed = "1";

  let rafId = 0;
  let lastHeight = 0;
  const emitHeight = () => {
    rafId = 0;
    const height = Math.ceil(document.documentElement.scrollHeight);
    if (height > 0 && height !== lastHeight) {
      lastHeight = height;
      window.parent.postMessage({ type: "aifocus:lab-height", height }, "*");
    }
  };
  const scheduleHeightPost = () => {
    if (rafId !== 0) return;
    rafId = window.requestAnimationFrame(emitHeight);
  };

  if (typeof ResizeObserver === "function") {
    const observer = new ResizeObserver(scheduleHeightPost);
    observer.observe(document.documentElement);
    if (document.body) {
      observer.observe(document.body);
    }
  }
  window.addEventListener("load", scheduleHeightPost, { once: true });
  scheduleHeightPost();
}

initEmbedBridge();

const topicSurface = /** @type {HTMLDivElement} */ (/** @type {unknown} */ (document.getElementById("topic-surface")));
const audienceSelect = /** @type {HTMLSelectElement} */ (/** @type {unknown} */ (document.getElementById("audience-select")));
const constraintsSelect = /** @type {HTMLSelectElement} */ (/** @type {unknown} */ (document.getElementById("constraints-select")));
const chunkDelaySelect = /** @type {HTMLSelectElement} */ (/** @type {unknown} */ (document.getElementById("chunk-delay-select")));
const mutationBadge = /** @type {HTMLSpanElement} */ (/** @type {unknown} */ (document.getElementById("mutation-badge")));
const embedStatusPill = /** @type {HTMLSpanElement | null} */ (/** @type {unknown} */ (document.getElementById("embed-status-pill")));

const metricAborted = /** @type {HTMLOutputElement} */ (/** @type {unknown} */ (document.getElementById("metric-aborted")));
const metricCacheHits = /** @type {HTMLOutputElement} */ (/** @type {unknown} */ (document.getElementById("metric-cache-hits")));
const metricEdgeRequests = /** @type {HTMLOutputElement} */ (/** @type {unknown} */ (document.getElementById("metric-edge-requests")));
const metricCacheWave = /** @type {HTMLOutputElement} */ (/** @type {unknown} */ (document.getElementById("metric-cache-wave")));

const wireLog = /** @type {HTMLOListElement} */ (/** @type {unknown} */ (document.getElementById("wire-log")));
const wireEndpoint = /** @type {HTMLSpanElement} */ (/** @type {unknown} */ (document.getElementById("wire-endpoint")));
const cacheInspectorJson = /** @type {HTMLElement} */ (document.getElementById("cache-inspector-json"));
const planInspectorJson = /** @type {HTMLElement} */ (document.getElementById("plan-inspector-json"));

const btnRunRace = /** @type {HTMLButtonElement} */ (/** @type {unknown} */ (document.getElementById("btn-run-race")));
const btnRunStorm = /** @type {HTMLButtonElement} */ (/** @type {unknown} */ (document.getElementById("btn-run-storm")));
const comparatorSummary = /** @type {HTMLDivElement} */ (/** @type {unknown} */ (document.getElementById("comparator-summary")));
const naiveCard = /** @type {HTMLElement} */ (document.getElementById("comparator-card-naive"));
const controlledCard = /** @type {HTMLElement} */ (document.getElementById("comparator-card-controlled"));
const naiveStatusPill = /** @type {HTMLSpanElement} */ (/** @type {unknown} */ (document.getElementById("naive-status-pill")));
const controlledStatusPill = /** @type {HTMLSpanElement} */ (/** @type {unknown} */ (document.getElementById("controlled-status-pill")));
const naiveStartedEl = /** @type {HTMLOutputElement} */ (/** @type {unknown} */ (document.getElementById("naive-started")));
const naiveAbortsEl = /** @type {HTMLOutputElement} */ (/** @type {unknown} */ (document.getElementById("naive-aborts")));
const naiveStaleEl = /** @type {HTMLOutputElement} */ (/** @type {unknown} */ (document.getElementById("naive-stale")));
const naiveRevEl = /** @type {HTMLOutputElement} */ (/** @type {unknown} */ (document.getElementById("naive-rev")));
const naiveWritesEl = /** @type {HTMLDivElement} */ (/** @type {unknown} */ (document.getElementById("naive-writes")));
const naiveOutputEl = /** @type {HTMLElement} */ (document.getElementById("naive-output"));
const controlledStartedEl = /** @type {HTMLOutputElement} */ (/** @type {unknown} */ (document.getElementById("controlled-started")));
const controlledAbortsEl = /** @type {HTMLOutputElement} */ (/** @type {unknown} */ (document.getElementById("controlled-aborts")));
const controlledAvoidedEl = /** @type {HTMLOutputElement} */ (/** @type {unknown} */ (document.getElementById("controlled-avoided")));
const controlledRevEl = /** @type {HTMLOutputElement} */ (/** @type {unknown} */ (document.getElementById("controlled-rev")));
const controlledWritesEl = /** @type {HTMLDivElement} */ (/** @type {unknown} */ (document.getElementById("controlled-writes")));
const controlledOutputEl = /** @type {HTMLElement} */ (document.getElementById("controlled-output"));

const btnTryBurst = /** @type {HTMLButtonElement} */ (/** @type {unknown} */ (document.getElementById("btn-try-burst")));
const btnTryAudience = /** @type {HTMLButtonElement} */ (/** @type {unknown} */ (document.getElementById("btn-try-audience")));
const btnTryDomEdit = /** @type {HTMLButtonElement} */ (/** @type {unknown} */ (document.getElementById("btn-try-dom-edit")));
const btnColdReset = /** @type {HTMLButtonElement} */ (/** @type {unknown} */ (document.getElementById("btn-cold-reset")));
const btnAbortAll = /** @type {HTMLButtonElement} */ (/** @type {unknown} */ (document.getElementById("btn-abort-all")));
const btnClearLog = /** @type {HTMLButtonElement} */ (/** @type {unknown} */ (document.getElementById("btn-clear-log")));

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

/** @returns {string} */
function readTopicText() {
  const raw = (topicSurface.textContent ?? "").replace(/\u00a0/g, " ").replace(/[\r\n]+/g, " ").trim();
  return raw || "(empty topic)";
}

/**
 * @param {string} iso
 * @returns {string}
 */
function formatTime(iso) {
  return iso.slice(11, 23);
}

/**
 * Appends a structured row to the dark Execution Timeline using DOM APIs only.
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

  item.appendChild(timeSpan);
  item.appendChild(waveSpan);
  item.appendChild(tagSpan);
  item.appendChild(msgSpan);
  wireLog.insertBefore(item, wireLog.firstChild);

  while (wireLog.children.length > 80 && wireLog.lastElementChild) {
    wireLog.removeChild(wireLog.lastElementChild);
  }
}

const edgeStreamExecutor = createFetchStepExecutor({
  getChunkDelayMs: () => Number(chunkDelaySelect.value) || 90,
  onRequest({ nodeId, depHash, generation, chunkDelayMs }) {
    appendWireLog(
      "stream",
      "HTTP POST",
      generation,
      `/api/stream-step -> ${nodeId} (#${depHash.slice(0, 8)}, delay=${chunkDelayMs}ms)`
    );
  },
  onResponse(response, { nodeId }) {
    wireEndpoint.textContent = `POST /api/stream-step · ${response.status} · ${response.headers.get("content-type") ?? "ndjson"} · node=${nodeId}`;
  },
});

const comparatorExecutor = createFetchStepExecutor({
  onResponse(response, { nodeId, chunkDelayMs }) {
    wireEndpoint.textContent = `POST /api/stream-step · ${response.status} · comparator=${nodeId} (${chunkDelayMs}ms/chunk)`;
  },
});

/**
 * Derives aggregate connector status for Stage 1 nodes.
 * @param {import("./lib/signal-dag.d.ts").NodeStatus} a
 * @param {import("./lib/signal-dag.d.ts").NodeStatus} b
 * @returns {import("./lib/signal-dag.d.ts").NodeStatus}
 */
function combineStageStatus(a, b) {
  if (a === "streaming" || b === "streaming") return "streaming";
  if (a === "error" || b === "error") return "error";
  if (a === "aborted" || b === "aborted") return "aborted";
  if (a === "cached" || b === "cached") return "cached";
  if (a === "completed" && b === "completed") return "completed";
  return "idle";
}

/**
 * @param {import("./lib/signal-dag.d.ts").SchedulerSnapshot} snapshot
 */
function renderSnapshot(snapshot) {
  metricAborted.textContent = String(snapshot.metrics.abortedCount);
  metricCacheHits.textContent = String(snapshot.metrics.cacheHits);
  metricEdgeRequests.textContent = String(snapshot.metrics.edgeRequests);
  metricCacheWave.textContent = `${snapshot.metrics.cacheSize} / #${snapshot.metrics.generation}`;

  const dagValTopic = document.getElementById("dag-val-topic");
  const dagValAudience = document.getElementById("dag-val-audience");
  const dagValConstraints = document.getElementById("dag-val-constraints");
  if (dagValTopic) dagValTopic.textContent = snapshot.signals.topic;
  if (dagValAudience) dagValAudience.textContent = snapshot.signals.audience;
  if (dagValConstraints) dagValConstraints.textContent = snapshot.signals.constraints;

  for (const nodeId of COMPUTE_ORDER) {
    const state = snapshot.nodeStates[nodeId];
    const dagNode = document.getElementById(`dag-node-${nodeId}`);
    const dagBadge = document.getElementById(`dag-badge-${nodeId}`);
    const dagStatus = document.getElementById(`dag-status-${nodeId}`);
    const card = document.getElementById(`card-${nodeId}`);
    const pill = document.getElementById(`pill-${nodeId}`);
    const meta = document.getElementById(`meta-${nodeId}`);
    const hashEl = document.getElementById(`hash-${nodeId}`);
    const outEl = document.getElementById(`out-${nodeId}`);
    const hashShort = state.depHash ? state.depHash.slice(0, 8) : "--------";

    if (dagNode) dagNode.setAttribute("data-state", state.status);
    if (dagBadge) {
      dagBadge.setAttribute("data-state", state.status);
      dagBadge.textContent = state.status;
    }
    if (dagStatus) {
      dagStatus.textContent = `${state.chunkCount}/${state.totalChunks} chunks · #${hashShort}`;
    }
    if (card) card.setAttribute("data-state", state.status);
    if (pill) {
      pill.setAttribute("data-state", state.status);
      pill.textContent = state.status;
    }
    if (meta) {
      meta.textContent = `${state.chunkCount}/${state.totalChunks} chunks · ${state.durationMs} ms`;
    }
    if (hashEl) {
      hashEl.textContent = `#${hashShort}`;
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

  document
    .getElementById("dag-conn-stage1")
    ?.setAttribute("data-state", combineStageStatus(outlineState, complianceState));
  document.getElementById("dag-conn-stage2")?.setAttribute("data-state", finalState);

  if (embedStatusPill) {
    if (outlineState === "streaming" || complianceState === "streaming" || finalState === "streaming") {
      embedStatusPill.textContent = `Wave #${snapshot.metrics.generation} streaming`;
    } else if (snapshot.metrics.generation > 0) {
      embedStatusPill.textContent = `Wave #${snapshot.metrics.generation} settled · ${snapshot.metrics.abortedCount} aborts · ${snapshot.metrics.cacheHits} hits`;
    }
  }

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

// Comparator & Abort-Storm live state
/** @type {AbortController | null} */
let activeComparatorController = null;
/** @type {import("./lib/signal-dag.d.ts").RaceModeSummary | null} */
let latestNaiveSummary = null;
/** @type {import("./lib/signal-dag.d.ts").RaceModeSummary | null} */
let latestControlledSummary = null;

/**
 * @param {import("./lib/signal-dag.d.ts").RaceWriteRecord[]} writes
 * @returns {string}
 */
function formatWriteOrder(writes) {
  if (writes.length === 0) return "Write order: streaming...";
  const items = writes.slice(-8).map((w) => `rev ${w.rev}${w.stale ? " (STALE)" : " (fresh)"}`);
  const prefix = writes.length > 8 ? `... (${writes.length} writes): ` : "Write order: ";
  return `${prefix}${items.join(" -> ")}`;
}

/**
 * @param {import("./lib/signal-dag.d.ts").RaceModeSummary} summary
 * @param {boolean} isRunning
 */
function renderNaiveSummary(summary, isRunning) {
  latestNaiveSummary = summary;
  naiveStartedEl.textContent = String(summary.requestsStarted);
  naiveAbortsEl.textContent = String(summary.abortsIssued);
  naiveStaleEl.textContent = String(summary.staleWrites);
  naiveRevEl.textContent =
    summary.finalRev !== null ? `rev ${summary.finalRev}/${summary.expectedRev}` : "-";
  naiveWritesEl.textContent = formatWriteOrder(summary.writes);
  if (summary.finalOutput) {
    naiveOutputEl.textContent = summary.finalOutput;
  }

  const state =
    summary.staleWrites > 0
      ? "stale-overwrite"
      : isRunning
        ? "running"
        : summary.domCorrupted
          ? "stale-overwrite"
          : "verified";
  naiveCard.setAttribute("data-state", state);
  naiveStatusPill.setAttribute("data-state", state);
  naiveStatusPill.textContent =
    state === "stale-overwrite"
      ? `${summary.staleWrites} stale write${summary.staleWrites === 1 ? "" : "s"}`
      : isRunning
        ? "racing..."
        : "settled";

  if (latestControlledSummary) {
    const avoided = Math.max(0, summary.staleWrites - latestControlledSummary.staleWrites);
    controlledAvoidedEl.textContent = String(avoided);
  }
}

/**
 * @param {import("./lib/signal-dag.d.ts").RaceModeSummary} summary
 * @param {boolean} isRunning
 */
function renderControlledSummary(summary, isRunning) {
  latestControlledSummary = summary;
  controlledStartedEl.textContent = String(summary.requestsStarted);
  controlledAbortsEl.textContent = String(summary.abortsIssued);
  const avoided = latestNaiveSummary
    ? Math.max(0, latestNaiveSummary.staleWrites - summary.staleWrites)
    : 0;
  controlledAvoidedEl.textContent = String(avoided);
  controlledRevEl.textContent =
    summary.finalRev !== null ? `rev ${summary.finalRev}/${summary.expectedRev}` : "-";
  controlledWritesEl.textContent =
    summary.writes.length > 0
      ? `${formatWriteOrder(summary.writes)} · ${summary.abortsIssued} aborted`
      : `Superseded aborts issued: ${summary.abortsIssued}`;
  if (summary.finalOutput) {
    controlledOutputEl.textContent = summary.finalOutput;
  }

  const state = summary.domCorrupted ? "stale-overwrite" : isRunning ? "running" : "verified";
  controlledCard.setAttribute("data-state", state);
  controlledStatusPill.setAttribute("data-state", state);
  controlledStatusPill.textContent = isRunning
    ? `${summary.abortsIssued} aborted`
    : summary.domCorrupted
      ? "mismatch"
      : "0 stale writes";
}

/**
 * Executes either the 3-edit inverted-latency race or the 20-edit abort-storm comparison.
 * @param {"race" | "storm"} kind
 */
async function executeComparison(kind) {
  if (activeComparatorController) {
    activeComparatorController.abort("superseded");
  }
  const controller = new AbortController();
  activeComparatorController = controller;
  latestNaiveSummary = null;
  latestControlledSummary = null;

  btnRunRace.disabled = true;
  btnRunStorm.disabled = true;

  const isStorm = kind === "storm";
  const label = isStorm ? "Abort-Storm (20 edits / 300ms)" : "Inverted-Latency Race (3 edits)";
  comparatorSummary.setAttribute("data-state", "running");
  comparatorSummary.textContent = `Running ${label} against POST /api/stream-step...`;
  naiveOutputEl.textContent = "Dispatching uncancelled fetch() requests...";
  controlledOutputEl.textContent = "Dispatching AbortController-managed DAG requests...";

  appendWireLog(
    "mutation",
    isStorm ? "STORM" : "RACE",
    scheduler.getSnapshot().metrics.generation,
    `Started ${label} (Naive uncancelled fetch vs Controlled SignalDagScheduler)`
  );

  try {
    const result = isStorm
      ? await runAbortStorm({
          count: 20,
          windowMs: 300,
          maxChunkDelayMs: 45,
          minChunkDelayMs: 5,
          audience: audienceSelect.value,
          constraints: constraintsSelect.value,
          executor: comparatorExecutor,
          signal: controller.signal,
          onNaiveUpdate: (s) => renderNaiveSummary(s, true),
          onControlledUpdate: (s) => renderControlledSummary(s, true),
        })
      : await runNaiveVsControlledComparison({
          revisions: DEFAULT_INVERTED_RACE_REVISIONS.map((r) => ({ ...r })),
          audience: audienceSelect.value,
          constraints: constraintsSelect.value,
          executor: comparatorExecutor,
          signal: controller.signal,
          onNaiveUpdate: (s) => renderNaiveSummary(s, true),
          onControlledUpdate: (s) => renderControlledSummary(s, true),
        });

    if (controller.signal.aborted) return;

    renderNaiveSummary(result.naive, false);
    renderControlledSummary(result.controlled, false);
    controlledAvoidedEl.textContent = String(result.staleWritesAvoided);

    comparatorSummary.setAttribute("data-state", "verified");
    comparatorSummary.textContent =
      `${label} finished in ${result.durationMs}ms · ` +
      `Naive: ${result.naive.requestsStarted} started, 0 aborts, ${result.naive.staleWrites} stale DOM write(s) (ended on rev ${result.naive.finalRev}/${result.naive.expectedRev}) · ` +
      `Controlled: ${result.controlled.requestsStarted} started, ${result.controlled.abortsIssued} aborted, 0 stale writes (${result.staleWritesAvoided} stale write(s) avoided, ended on rev ${result.controlled.finalRev}/${result.controlled.expectedRev}).`;

    appendWireLog(
      "complete",
      isStorm ? "STORM DONE" : "RACE DONE",
      scheduler.getSnapshot().metrics.generation,
      `Naive staleWrites=${result.naive.staleWrites} (final rev ${result.naive.finalRev}) vs Controlled aborts=${result.controlled.abortsIssued}, staleWrites=${result.controlled.staleWrites} (avoided=${result.staleWritesAvoided})`
    );
  } finally {
    if (activeComparatorController === controller) {
      activeComparatorController = null;
      btnRunRace.disabled = false;
      btnRunStorm.disabled = false;
    }
  }
}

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

/** @type {number[]} */
let burstTimers = [];
function clearBurstTimers() {
  for (const timer of burstTimers) {
    window.clearTimeout(timer);
  }
  burstTimers = [];
}

btnRunRace.addEventListener("click", () => {
  void executeComparison("race");
});

btnRunStorm.addEventListener("click", () => {
  void executeComparison("storm");
});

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
  if (activeComparatorController) {
    activeComparatorController.abort("manual-abort");
    activeComparatorController = null;
    btnRunRace.disabled = false;
    btnRunStorm.disabled = false;
  }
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

// Syntax-highlight static setup code blocks via pure DOM APIs.
for (const codeEl of document.querySelectorAll("code[data-lang]")) {
  if (codeEl instanceof HTMLElement && codeEl !== cacheInspectorJson && codeEl !== planInspectorJson) {
    highlightElement(codeEl);
  }
}

// Initial cold pipeline run on page load.
renderSnapshot(scheduler.getSnapshot());
void scheduler.runAll();
