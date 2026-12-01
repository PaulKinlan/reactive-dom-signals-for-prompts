/** @type {readonly import("./signal-dag.d.ts").SignalKey[]} */
export const SIGNAL_KEYS = Object.freeze(["topic", "audience", "constraints"]);
/** @type {readonly import("./signal-dag.d.ts").ComputeNodeId[]} */
export const COMPUTE_ORDER = Object.freeze(["node-outline", "node-compliance", "node-final-draft"]);

/** @type {import("./signal-dag.d.ts").SignalValues} */
export const DEFAULT_SIGNALS = Object.freeze({
  topic: "Incremental DOM invalidation for streaming prompt pipelines",
  audience: "browser-engineers",
  constraints: "strict-csp-zero-innerhtml",
});

/** @type {Record<import("./signal-dag.d.ts").DagNodeId, import("./signal-dag.d.ts").NodeSpec>} */
export const DAG_SPEC = Object.freeze({
  topic: Object.freeze({ id: "topic", kind: "signal", deps: Object.freeze([]), label: "Source: topic" }),
  audience: Object.freeze({ id: "audience", kind: "signal", deps: Object.freeze([]), label: "Source: audience" }),
  constraints: Object.freeze({ id: "constraints", kind: "signal", deps: Object.freeze([]), label: "Source: constraints" }),
  "node-outline": Object.freeze({
    id: "node-outline",
    kind: "compute",
    deps: /** @type {readonly import("./signal-dag.d.ts").DagNodeId[]} */ (Object.freeze(["topic", "audience"])),
    label: "node-outline",
  }),
  "node-compliance": Object.freeze({
    id: "node-compliance",
    kind: "compute",
    deps: /** @type {readonly import("./signal-dag.d.ts").DagNodeId[]} */ (Object.freeze(["constraints"])),
    label: "node-compliance",
  }),
  "node-final-draft": Object.freeze({
    id: "node-final-draft",
    kind: "compute",
    deps: /** @type {readonly import("./signal-dag.d.ts").DagNodeId[]} */ (Object.freeze(["node-outline", "node-compliance"])),
    label: "node-final-draft",
  }),
});

/**
 * Deterministic canonical JSON serialization with sorted keys.
 * @param {unknown} value
 * @returns {string}
 */
export function canonicalJson(value) {
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => canonicalJson(item)).join(",")}]`;
  }
  const obj = /** @type {Record<string, unknown>} */ (value);
  const keys = Object.keys(obj).sort();
  const entries = keys.map((key) => `${JSON.stringify(key)}:${canonicalJson(obj[key])}`);
  return `{${entries.join(",")}}`;
}

/**
 * Dual-seed 32-bit FNV-1a hex digest (16 hex characters) for deterministic dependency hashing.
 * @param {import("./signal-dag.d.ts").ComputeNodeId} nodeId
 * @param {Record<string, string>} inputs
 * @returns {string}
 */
export function computeDependencyHash(nodeId, inputs) {
  const payload = `${nodeId}:${canonicalJson(inputs)}`;
  let h1 = 0x811c9dc5;
  let h2 = 0x050c5d1f;
  for (let i = 0; i < payload.length; i += 1) {
    const code = payload.charCodeAt(i);
    h1 ^= code;
    h1 = Math.imul(h1, 0x01000193) >>> 0;
    h2 ^= code + ((i & 0xff) << 1);
    h2 = Math.imul(h2, 0x01000193) >>> 0;
  }
  return `${h1.toString(16).padStart(8, "0")}${h2.toString(16).padStart(8, "0")}`;
}

/**
 * Returns compute node IDs transitively dependent on changedKey in topological order.
 * @param {import("./signal-dag.d.ts").SignalKey | "all" | null | undefined} changedKey
 * @returns {import("./signal-dag.d.ts").ComputeNodeId[]}
 */
export function getDirtyComputeNodes(changedKey) {
  if (!changedKey || changedKey === "all") {
    return [...COMPUTE_ORDER];
  }
  /** @type {Set<string>} */
  const dirty = new Set();
  for (const nodeId of COMPUTE_ORDER) {
    const deps = DAG_SPEC[nodeId].deps;
    if (deps.some((dep) => dep === changedKey || dirty.has(dep))) {
      dirty.add(nodeId);
    }
  }
  return /** @type {import("./signal-dag.d.ts").ComputeNodeId[]} */ ([...dirty]);
}

/**
 * Extracts exact input object required for a given compute node.
 * @param {import("./signal-dag.d.ts").ComputeNodeId} nodeId
 * @param {import("./signal-dag.d.ts").SignalValues} signals
 * @param {Partial<Record<import("./signal-dag.d.ts").ComputeNodeId, string>>} nodeOutputs
 * @returns {Record<string, string>}
 */
export function buildNodeInputs(nodeId, signals, nodeOutputs) {
  if (nodeId === "node-outline") {
    return {
      topic: String(signals.topic ?? ""),
      audience: String(signals.audience ?? ""),
    };
  }
  if (nodeId === "node-compliance") {
    return {
      constraints: String(signals.constraints ?? ""),
    };
  }
  return {
    outline: String(nodeOutputs["node-outline"] ?? ""),
    compliance: String(nodeOutputs["node-compliance"] ?? ""),
  };
}

/**
 * @param {Map<string, import("./signal-dag.d.ts").CacheEntry> | Record<string, import("./signal-dag.d.ts").CacheEntry> | undefined} cache
 * @param {string} depHash
 * @param {string} canonicalInputs
 * @returns {import("./signal-dag.d.ts").CacheEntry | null}
 */
function lookupCache(cache, depHash, canonicalInputs) {
  if (!cache) return null;
  const entry = cache instanceof Map ? cache.get(depHash) : cache[depHash];
  if (!entry) return null;
  if (entry.canonicalInputs && entry.canonicalInputs !== canonicalInputs) {
    return null;
  }
  return entry;
}

/**
 * Pure deterministic DAG recompute planner. Does not mutate prevState.
 * @param {import("./signal-dag.d.ts").PlanStateInput} prevState
 * @param {import("./signal-dag.d.ts").SignalKey | "all" | null} changedKey
 * @param {Partial<import("./signal-dag.d.ts").SignalValues>} [newValues]
 * @returns {import("./signal-dag.d.ts").RecomputePlan}
 */
export function planRecompute(prevState, changedKey, newValues = {}) {
  const prevSignals = prevState?.signals ?? DEFAULT_SIGNALS;
  const nextSignals = structuredClone({
    topic: String(prevSignals.topic ?? DEFAULT_SIGNALS.topic),
    audience: String(prevSignals.audience ?? DEFAULT_SIGNALS.audience),
    constraints: String(prevSignals.constraints ?? DEFAULT_SIGNALS.constraints),
    ...(newValues ?? {}),
  });

  const dirtyNodes = getDirtyComputeNodes(changedKey);
  const dirtySet = new Set(dirtyNodes);
  const preservedNodes = /** @type {import("./signal-dag.d.ts").ComputeNodeId[]} */ (
    COMPUTE_ORDER.filter((id) => !dirtySet.has(id))
  );
  const activeSet = new Set(prevState?.activeNodeIds ?? []);
  const prevNodeStates = prevState?.nodeStates ?? {};

  /** @type {import("./signal-dag.d.ts").ComputeNodeId[]} */
  const abortTargets = [];
  for (const nodeId of dirtyNodes) {
    if (activeSet.has(nodeId)) {
      abortTargets.push(nodeId);
    }
  }

  /** @type {Partial<Record<import("./signal-dag.d.ts").ComputeNodeId, string>>} */
  const resolvedOutputs = {};
  /** @type {Set<import("./signal-dag.d.ts").ComputeNodeId>} */
  const pendingCompute = new Set();
  /** @type {import("./signal-dag.d.ts").PlanStep[]} */
  const steps = [];

  for (const nodeId of COMPUTE_ORDER) {
    const spec = DAG_SPEC[nodeId];
    const isDirty = dirtySet.has(nodeId);
    const shouldAbortActive = activeSet.has(nodeId) && isDirty;
    const depsKnown = spec.deps.every(
      (dep) => !pendingCompute.has(/** @type {import("./signal-dag.d.ts").ComputeNodeId} */ (dep))
    );

    if (!isDirty) {
      if (activeSet.has(nodeId)) {
        pendingCompute.add(nodeId);
        steps.push({
          nodeId,
          deps: spec.deps,
          action: "await-inflight",
          depHash: null,
          shouldAbortActive: false,
          cachedOutput: null,
          reason: "sibling-still-streaming",
        });
        continue;
      }

      const prevSnap = prevNodeStates[nodeId];
      const inputs = buildNodeInputs(nodeId, nextSignals, resolvedOutputs);
      const depHash = computeDependencyHash(nodeId, inputs);
      const canonicalInputs = canonicalJson({ nodeId, inputs });
      const cacheEntry = lookupCache(prevState?.cache, depHash, canonicalInputs);

      if (
        prevSnap &&
        (prevSnap.status === "completed" || prevSnap.status === "cached") &&
        prevSnap.depHash === depHash &&
        typeof prevSnap.output === "string"
      ) {
        const cloned = structuredClone(prevSnap.output);
        resolvedOutputs[nodeId] = cloned;
        steps.push({
          nodeId,
          deps: spec.deps,
          action: "reuse-sibling",
          depHash,
          shouldAbortActive: false,
          cachedOutput: cloned,
          reason: "upstream-unchanged",
        });
        continue;
      }

      if (cacheEntry) {
        const cloned = structuredClone(cacheEntry.output);
        resolvedOutputs[nodeId] = cloned;
        steps.push({
          nodeId,
          deps: spec.deps,
          action: "cache-hit",
          depHash,
          shouldAbortActive: false,
          cachedOutput: cloned,
          reason: "memo-cache-hit",
        });
        continue;
      }

      pendingCompute.add(nodeId);
      steps.push({
        nodeId,
        deps: spec.deps,
        action: "recompute",
        depHash,
        shouldAbortActive: false,
        cachedOutput: null,
        reason: "sibling-missing-output",
      });
      continue;
    }

    if (depsKnown) {
      const inputs = buildNodeInputs(nodeId, nextSignals, resolvedOutputs);
      const depHash = computeDependencyHash(nodeId, inputs);
      const canonicalInputs = canonicalJson({ nodeId, inputs });
      const cacheEntry = lookupCache(prevState?.cache, depHash, canonicalInputs);

      if (cacheEntry) {
        const cloned = structuredClone(cacheEntry.output);
        resolvedOutputs[nodeId] = cloned;
        steps.push({
          nodeId,
          deps: spec.deps,
          action: "cache-hit",
          depHash,
          shouldAbortActive,
          cachedOutput: cloned,
          reason: "memo-cache-hit",
        });
        continue;
      }

      pendingCompute.add(nodeId);
      steps.push({
        nodeId,
        deps: spec.deps,
        action: "recompute",
        depHash,
        shouldAbortActive,
        cachedOutput: null,
        reason: "signal-dirty",
      });
      continue;
    }

    pendingCompute.add(nodeId);
    steps.push({
      nodeId,
      deps: spec.deps,
      action: "recompute",
      depHash: null,
      shouldAbortActive,
      cachedOutput: null,
      reason: "upstream-dirty",
    });
  }

  return {
    generation: (prevState?.generation ?? 0) + 1,
    changedKey,
    nextSignals,
    dirtyNodes,
    preservedNodes,
    abortTargets,
    steps,
  };
}

/**
 * @param {import("./signal-dag.d.ts").ComputeNodeId} nodeId
 * @returns {import("./signal-dag.d.ts").NodeSnapshot}
 */
function createIdleNodeSnapshot(nodeId) {
  return {
    nodeId,
    status: "idle",
    output: "",
    partialText: "",
    chunkCount: 0,
    totalChunks: 8,
    depHash: null,
    durationMs: 0,
    generation: 0,
    error: null,
  };
}

/**
 * Default Edge Worker streaming executor over /api/stream-step.
 * @param {import("./signal-dag.d.ts").ComputeNodeId} nodeId
 * @param {import("./signal-dag.d.ts").ExecutorContext} context
 * @param {AbortSignal} signal
 * @returns {Promise<{ text: string, chunkCount: number }>}
 */
async function defaultFetchExecutor(nodeId, context, signal) {
  const response = await fetch("/api/stream-step", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      nodeId,
      inputs: context.inputs,
      depHash: context.depHash,
      generation: context.generation,
    }),
    signal,
  });

  if (!response.ok || !response.body) {
    throw new Error(`HTTP ${response.status} streaming ${nodeId}`);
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
      let newlineIndex = buffer.indexOf("\n");
      while (newlineIndex !== -1) {
        const line = buffer.slice(0, newlineIndex).trim();
        buffer = buffer.slice(newlineIndex + 1);
        if (line) {
          const parsed = JSON.parse(line);
          const delta = String(parsed.delta ?? "");
          fullText += delta;
          chunkCount += 1;
          context.onChunk(delta, {
            seq: Number(parsed.seq ?? chunkCount),
            total: Number(parsed.total ?? 8),
            elapsedMs: Number(parsed.elapsedMs ?? 0),
          });
        }
        newlineIndex = buffer.indexOf("\n");
      }
    }
    const tail = buffer.trim();
    if (tail) {
      const parsed = JSON.parse(tail);
      const delta = String(parsed.delta ?? "");
      fullText += delta;
      chunkCount += 1;
      context.onChunk(delta, {
        seq: Number(parsed.seq ?? chunkCount),
        total: Number(parsed.total ?? 8),
        elapsedMs: Number(parsed.elapsedMs ?? 0),
      });
    }
  } finally {
    reader.releaseLock();
  }

  return { text: fullText, chunkCount };
}

/**
 * Checks whether an error or reason represents cancellation.
 * @param {unknown} err
 * @param {AbortSignal} signal
 * @returns {boolean}
 */
function isAbortError(err, signal) {
  if (signal.aborted) return true;
  if (err === "superseded") return true;
  if (err && typeof err === "object" && "name" in err && err.name === "AbortError") {
    return true;
  }
  return false;
}

export class SignalDagScheduler {
  /**
   * @param {import("./signal-dag.d.ts").SignalDagSchedulerOptions} [options]
   */
  constructor(options = {}) {
    /** @type {import("./signal-dag.d.ts").SignalValues} */
    this._signals = structuredClone({
      ...DEFAULT_SIGNALS,
      ...(options.initialSignals ?? {}),
    });
    /** @type {import("./signal-dag.d.ts").StepExecutor} */
    this._executor = options.executor ?? defaultFetchExecutor;
    /** @type {((event: import("./signal-dag.d.ts").SchedulerEvent) => void) | undefined} */
    this._onEvent = options.onEvent;
    /** @type {Map<string, import("./signal-dag.d.ts").CacheEntry>} */
    this._cache = new Map();
    /** @type {Record<import("./signal-dag.d.ts").ComputeNodeId, import("./signal-dag.d.ts").NodeSnapshot>} */
    this._nodeStates = {
      "node-outline": createIdleNodeSnapshot("node-outline"),
      "node-compliance": createIdleNodeSnapshot("node-compliance"),
      "node-final-draft": createIdleNodeSnapshot("node-final-draft"),
    };
    /** @type {Map<import("./signal-dag.d.ts").ComputeNodeId, { controller: AbortController, generation: number, promise: Promise<import("./signal-dag.d.ts").RunNodeResult> }>} */
    this._inFlight = new Map();
    this._abortedCount = 0;
    this._cacheHits = 0;
    this._edgeRequests = 0;
    this._generation = 0;
    /** @type {import("./signal-dag.d.ts").RecomputePlan | null} */
    this._lastPlan = null;
  }

  /** @returns {import("./signal-dag.d.ts").SchedulerMetrics} */
  _metrics() {
    return {
      abortedCount: this._abortedCount,
      cacheHits: this._cacheHits,
      edgeRequests: this._edgeRequests,
      cacheSize: this._cache.size,
      generation: this._generation,
    };
  }

  /**
   * @param {Omit<import("./signal-dag.d.ts").SchedulerEvent, "timestamp" | "metrics">} payload
   */
  _emit(payload) {
    if (!this._onEvent) return;
    this._onEvent({
      ...payload,
      timestamp: new Date().toISOString(),
      metrics: this._metrics(),
    });
  }

  /**
   * @param {import("./signal-dag.d.ts").SignalKey} key
   * @returns {string}
   */
  getSignal(key) {
    return this._signals[key];
  }

  /** @returns {import("./signal-dag.d.ts").SchedulerSnapshot} */
  getSnapshot() {
    const cacheEntries = Array.from(this._cache.values()).map((entry) => ({
      depHash: entry.depHash,
      nodeId: entry.nodeId,
      inputs: structuredClone(entry.inputs),
      outputLength: entry.output.length,
      cachedAt: entry.cachedAt,
    }));
    return {
      signals: structuredClone(this._signals),
      nodeStates: structuredClone(this._nodeStates),
      metrics: this._metrics(),
      cacheEntries,
      lastPlan: this._lastPlan ? structuredClone(this._lastPlan) : null,
    };
  }

  /**
   * Aborts all currently active streams.
   * @param {string} [reason]
   * @returns {number}
   */
  abortAll(reason = "superseded") {
    let count = 0;
    for (const [nodeId, active] of this._inFlight.entries()) {
      this._inFlight.delete(nodeId);
      active.controller.abort(reason);
      this._abortedCount += 1;
      count += 1;
      this._nodeStates[nodeId].status = "aborted";
      this._emit({
        type: "node-aborted",
        generation: this._generation,
        nodeId,
        reason,
      });
    }
    return count;
  }

  /**
   * Resets node states and optionally clears cache and counters.
   * @param {{ clearCache?: boolean, resetCounters?: boolean }} [options]
   * @returns {import("./signal-dag.d.ts").SchedulerSnapshot}
   */
  reset(options = {}) {
    this.abortAll("reset");
    if (options.clearCache !== false) {
      this._cache.clear();
    }
    if (options.resetCounters) {
      this._abortedCount = 0;
      this._cacheHits = 0;
      this._edgeRequests = 0;
      this._generation = 0;
    }
    this._nodeStates = {
      "node-outline": createIdleNodeSnapshot("node-outline"),
      "node-compliance": createIdleNodeSnapshot("node-compliance"),
      "node-final-draft": createIdleNodeSnapshot("node-final-draft"),
    };
    this._lastPlan = null;
    return this.getSnapshot();
  }

  /**
   * Updates a single source signal and triggers incremental DAG recomputation.
   * @param {import("./signal-dag.d.ts").SignalKey} key
   * @param {string} value
   * @returns {Promise<import("./signal-dag.d.ts").WaveResult>}
   */
  updateSignal(key, value) {
    return this.updateSignals(key, { [key]: value });
  }

  /**
   * Triggers a full recompute across all compute nodes.
   * @param {{ bypassCache?: boolean }} [options]
   * @returns {Promise<import("./signal-dag.d.ts").WaveResult>}
   */
  runAll(options = {}) {
    if (options.bypassCache) {
      this._cache.clear();
    }
    return this.updateSignals("all", structuredClone(this._signals));
  }

  /**
   * Applies signal mutations, aborts superseded streams, reuses cached sibling nodes,
   * and executes dirty compute subgraphs in topological order.
   * @param {import("./signal-dag.d.ts").SignalKey | "all"} changedKey
   * @param {Partial<import("./signal-dag.d.ts").SignalValues>} newValues
   * @returns {Promise<import("./signal-dag.d.ts").WaveResult>}
   */
  async updateSignals(changedKey, newValues) {
    if (changedKey !== "all") {
      const nextVal = newValues?.[changedKey];
      const hasOtherChanges = Object.entries(newValues ?? {}).some(
        ([k, v]) =>
          k in this._signals &&
          this._signals[/** @type {import("./signal-dag.d.ts").SignalKey} */ (k)] !== String(v ?? "")
      );
      if (
        !hasOtherChanges &&
        (nextVal === undefined ||
          this._signals[changedKey] === String(nextVal)) &&
        this._generation > 0
      ) {
        return {
          generation: this._generation,
          superseded: false,
          plan:
            this._lastPlan ??
            planRecompute(
              {
                generation: this._generation,
                signals: this._signals,
                cache: this._cache,
                nodeStates: this._nodeStates,
                activeNodeIds: this._inFlight.keys(),
              },
              changedKey,
              newValues
            ),
          results: {},
          metrics: this._metrics(),
        };
      }
    }

    const plan = planRecompute(
      {
        generation: this._generation,
        signals: this._signals,
        cache: this._cache,
        nodeStates: this._nodeStates,
        activeNodeIds: this._inFlight.keys(),
      },
      changedKey,
      newValues
    );

    this._generation = plan.generation;
    this._signals = structuredClone(plan.nextSignals);
    this._lastPlan = structuredClone(plan);

    this._emit({
      type: "signal-changed",
      generation: plan.generation,
      changedKey,
    });

    for (const targetId of plan.abortTargets) {
      const active = this._inFlight.get(targetId);
      if (active) {
        this._inFlight.delete(targetId);
        active.controller.abort("superseded");
        this._abortedCount += 1;
        this._nodeStates[targetId].status = "aborted";
        this._emit({
          type: "node-aborted",
          generation: plan.generation,
          nodeId: targetId,
          reason: "superseded",
        });
      }
    }

    this._emit({
      type: "plan-created",
      generation: plan.generation,
      changedKey,
      plan: structuredClone(plan),
    });

    return this._executeWave(plan);
  }

  /**
   * Executes a planned recompute wave in parallel stage order.
   * @param {import("./signal-dag.d.ts").RecomputePlan} plan
   * @returns {Promise<import("./signal-dag.d.ts").WaveResult>}
   */
  async _executeWave(plan) {
    const waveGen = plan.generation;
    /** @type {Partial<Record<import("./signal-dag.d.ts").ComputeNodeId, import("./signal-dag.d.ts").RunNodeResult>>} */
    const results = {};
    /** @type {Partial<Record<import("./signal-dag.d.ts").ComputeNodeId, string>>} */
    const stageOutputs = {};

    const stepById = new Map(plan.steps.map((step) => [step.nodeId, step]));

    /**
     * Resolves a Stage 1 node ("node-outline" or "node-compliance").
     * @param {"node-outline" | "node-compliance"} nodeId
     */
    const resolveStageOne = async (nodeId) => {
      const step = stepById.get(nodeId);
      if (!step) return;

      if (step.action === "reuse-sibling" && step.cachedOutput !== null) {
        const cloned = structuredClone(step.cachedOutput);
        this._cacheHits += 1;
        this._nodeStates[nodeId] = {
          ...this._nodeStates[nodeId],
          status: "cached",
          output: cloned,
          partialText: cloned,
          depHash: step.depHash,
          generation: waveGen,
          error: null,
        };
        this._emit({
          type: "node-cache-hit",
          generation: waveGen,
          nodeId,
          depHash: step.depHash,
          reason: "reuse-sibling",
          output: cloned,
        });
        stageOutputs[nodeId] = cloned;
        results[nodeId] = {
          nodeId,
          status: "cached",
          depHash: step.depHash ?? "",
          output: cloned,
          fromCache: true,
          reason: "reuse-sibling",
          durationMs: 0,
        };
        return;
      }

      if (step.action === "await-inflight") {
        const active = this._inFlight.get(nodeId);
        if (active) {
          const res = await active.promise;
          results[nodeId] = res;
          if (res.status === "completed" || res.status === "cached") {
            stageOutputs[nodeId] = res.output;
          }
          return;
        }
      }

      const inputs = buildNodeInputs(nodeId, plan.nextSignals, stageOutputs);
      const res = await this.runNode(nodeId, inputs, { generation: waveGen });
      results[nodeId] = res;
      if (res.status === "completed" || res.status === "cached") {
        stageOutputs[nodeId] = res.output;
      }
    };

    await Promise.all([resolveStageOne("node-outline"), resolveStageOne("node-compliance")]);

    if (this._generation !== waveGen) {
      return {
        generation: waveGen,
        superseded: true,
        plan,
        results,
        metrics: this._metrics(),
      };
    }

    const outlineOk =
      results["node-outline"]?.status === "completed" ||
      results["node-outline"]?.status === "cached";
    const complianceOk =
      results["node-compliance"]?.status === "completed" ||
      results["node-compliance"]?.status === "cached";

    if (outlineOk && complianceOk) {
      const finalStep = stepById.get("node-final-draft");
      if (finalStep?.action === "reuse-sibling" && finalStep.cachedOutput !== null) {
        const cloned = structuredClone(finalStep.cachedOutput);
        this._cacheHits += 1;
        this._nodeStates["node-final-draft"] = {
          ...this._nodeStates["node-final-draft"],
          status: "cached",
          output: cloned,
          partialText: cloned,
          depHash: finalStep.depHash,
          generation: waveGen,
          error: null,
        };
        this._emit({
          type: "node-cache-hit",
          generation: waveGen,
          nodeId: "node-final-draft",
          depHash: finalStep.depHash,
          reason: "reuse-sibling",
          output: cloned,
        });
        results["node-final-draft"] = {
          nodeId: "node-final-draft",
          status: "cached",
          depHash: finalStep.depHash ?? "",
          output: cloned,
          fromCache: true,
          reason: "reuse-sibling",
          durationMs: 0,
        };
      } else {
        const finalInputs = buildNodeInputs("node-final-draft", plan.nextSignals, stageOutputs);
        const finalRes = await this.runNode("node-final-draft", finalInputs, {
          generation: waveGen,
        });
        results["node-final-draft"] = finalRes;
      }
    }

    const superseded = this._generation !== waveGen;
    if (!superseded) {
      this._emit({
        type: "pipeline-settled",
        generation: waveGen,
      });
    }

    return {
      generation: waveGen,
      superseded,
      plan,
      results,
      metrics: this._metrics(),
    };
  }

  /**
   * Async execution coordinator for a single compute node. Checks structuredClone
   * memoization cache first, manages AbortController lifecycle, and streams chunks.
   * @param {import("./signal-dag.d.ts").ComputeNodeId} nodeId
   * @param {Record<string, string>} inputs
   * @param {{ generation?: number, bypassCache?: boolean, signal?: AbortSignal }} [options]
   * @returns {Promise<import("./signal-dag.d.ts").RunNodeResult>}
   */
  async runNode(nodeId, inputs, options = {}) {
    const generation = options.generation ?? (this._generation || 1);
    const clonedInputs = structuredClone(inputs);
    const depHash = computeDependencyHash(nodeId, clonedInputs);
    const canonicalInputs = canonicalJson({ nodeId, inputs: clonedInputs });

    if (!options.bypassCache) {
      const cached = lookupCache(this._cache, depHash, canonicalInputs);
      if (cached) {
        const output = structuredClone(cached.output);
        this._cacheHits += 1;
        this._nodeStates[nodeId] = {
          nodeId,
          status: "cached",
          output,
          partialText: output,
          chunkCount: cached.chunkCount,
          totalChunks: cached.chunkCount || 8,
          depHash,
          durationMs: 0,
          generation,
          error: null,
        };
        this._emit({
          type: "node-cache-hit",
          generation,
          nodeId,
          depHash,
          reason: "memo-cache-hit",
          output,
        });
        return {
          nodeId,
          status: "cached",
          depHash,
          output,
          fromCache: true,
          reason: "memo-cache-hit",
          durationMs: 0,
        };
      }
    }

    const existing = this._inFlight.get(nodeId);
    if (existing) {
      this._inFlight.delete(nodeId);
      existing.controller.abort("superseded");
      this._abortedCount += 1;
      this._nodeStates[nodeId].status = "aborted";
      this._emit({
        type: "node-aborted",
        generation,
        nodeId,
        reason: "superseded",
      });
    }

    const controller = new AbortController();
    let removeCallerListener = () => {};
    if (options.signal) {
      if (options.signal.aborted) {
        controller.abort(options.signal.reason ?? "aborted");
      } else {
        const onOuterAbort = () => controller.abort(options.signal?.reason ?? "aborted");
        options.signal.addEventListener("abort", onOuterAbort, { once: true });
        removeCallerListener = () => options.signal?.removeEventListener("abort", onOuterAbort);
      }
    }

    const startedAt = Date.now();
    this._edgeRequests += 1;
    this._nodeStates[nodeId] = {
      nodeId,
      status: "streaming",
      output: "",
      partialText: "",
      chunkCount: 0,
      totalChunks: 8,
      depHash,
      durationMs: 0,
      generation,
      error: null,
    };

    const runPromise = (async () => {
      this._emit({
        type: "node-started",
        generation,
        nodeId,
        depHash,
      });

      let streamedText = "";
      let chunkCount = 0;

      try {
        const result = await this._executor(
          nodeId,
          {
            nodeId,
            inputs: structuredClone(clonedInputs),
            depHash,
            generation,
            onChunk: (chunkText, meta) => {
              if (controller.signal.aborted) return;
              streamedText += chunkText;
              chunkCount = meta?.seq ?? chunkCount + 1;
              const total = meta?.total ?? 8;
              const currentSnap = this._nodeStates[nodeId];
              if (this._inFlight.get(nodeId)?.controller === controller) {
                currentSnap.partialText = streamedText;
                currentSnap.chunkCount = chunkCount;
                currentSnap.totalChunks = total;
              }
              this._emit({
                type: "node-chunk",
                generation,
                nodeId,
                depHash,
                seq: chunkCount,
                total,
                chunkText,
              });
            },
          },
          controller.signal
        );

        if (controller.signal.aborted) {
          throw controller.signal.reason ?? new DOMException("Aborted", "AbortError");
        }

        const finalText = typeof result === "string" ? result : String(result?.text ?? streamedText);
        const finalChunks = typeof result === "string" ? chunkCount : Number(result?.chunkCount ?? chunkCount);
        const durationMs = Math.max(0, Date.now() - startedAt);
        const clonedOutput = structuredClone(finalText);

        this._cache.set(
          depHash,
          structuredClone({
            nodeId,
            depHash,
            canonicalInputs,
            inputs: clonedInputs,
            output: clonedOutput,
            chunkCount: finalChunks || 8,
            durationMs,
            cachedAt: new Date().toISOString(),
          })
        );

        if (this._inFlight.get(nodeId)?.controller === controller) {
          this._inFlight.delete(nodeId);
          this._nodeStates[nodeId] = {
            nodeId,
            status: "completed",
            output: clonedOutput,
            partialText: clonedOutput,
            chunkCount: finalChunks || 8,
            totalChunks: finalChunks || 8,
            depHash,
            durationMs,
            generation,
            error: null,
          };
        }

        this._emit({
          type: "node-completed",
          generation,
          nodeId,
          depHash,
          durationMs,
          output: clonedOutput,
        });

        return /** @type {import("./signal-dag.d.ts").RunNodeResult} */ ({
          nodeId,
          status: "completed",
          depHash,
          output: clonedOutput,
          fromCache: false,
          durationMs,
        });
      } catch (err) {
        const durationMs = Math.max(0, Date.now() - startedAt);
        const activeEntry = this._inFlight.get(nodeId);
        if (activeEntry?.controller === controller) {
          this._inFlight.delete(nodeId);
        }

        if (isAbortError(err, controller.signal)) {
          const reason = String(controller.signal.reason ?? "superseded");
          if (this._nodeStates[nodeId].generation === generation) {
            this._nodeStates[nodeId].status = "aborted";
            this._nodeStates[nodeId].durationMs = durationMs;
          }
          return /** @type {import("./signal-dag.d.ts").RunNodeResult} */ ({
            nodeId,
            status: "aborted",
            depHash,
            output: "",
            fromCache: false,
            reason,
            durationMs,
          });
        }

        const message = err instanceof Error ? err.message : String(err);
        if (this._nodeStates[nodeId].generation === generation) {
          this._nodeStates[nodeId].status = "error";
          this._nodeStates[nodeId].error = message;
          this._nodeStates[nodeId].durationMs = durationMs;
        }
        this._emit({
          type: "node-error",
          generation,
          nodeId,
          depHash,
          error: message,
        });
        return /** @type {import("./signal-dag.d.ts").RunNodeResult} */ ({
          nodeId,
          status: "error",
          depHash,
          output: "",
          fromCache: false,
          reason: message,
          durationMs,
        });
      } finally {
        removeCallerListener();
      }
    })();

    this._inFlight.set(nodeId, { controller, generation, promise: runPromise });
    return runPromise;
  }
}
