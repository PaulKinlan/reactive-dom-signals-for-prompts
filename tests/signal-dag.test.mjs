import assert from "node:assert/strict";
import test from "node:test";
import {
  DEFAULT_SIGNALS,
  SignalDagScheduler,
  computeDependencyHash,
  getDirtyComputeNodes,
  planRecompute,
} from "../public/lib/signal-dag.js";
import worker from "../src/worker.ts";

function abortableWait(ms, signal) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason ?? new DOMException("Aborted", "AbortError"));
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason ?? new DOMException("Aborted", "AbortError"));
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

test("getDirtyComputeNodes isolates topic/audience branch from node-compliance", () => {
  assert.deepEqual(getDirtyComputeNodes("topic"), ["node-outline", "node-final-draft"]);
  assert.deepEqual(getDirtyComputeNodes("audience"), ["node-outline", "node-final-draft"]);
  assert.deepEqual(getDirtyComputeNodes("constraints"), ["node-compliance", "node-final-draft"]);
  assert.deepEqual(getDirtyComputeNodes("all"), [
    "node-outline",
    "node-compliance",
    "node-final-draft",
  ]);
});

test("planRecompute is pure, isolates siblings, and targets only dirty active streams for abort", () => {
  const complianceHash = computeDependencyHash("node-compliance", {
    constraints: DEFAULT_SIGNALS.constraints,
  });
  const outlineHash = computeDependencyHash("node-outline", {
    topic: DEFAULT_SIGNALS.topic,
    audience: DEFAULT_SIGNALS.audience,
  });

  const prevState = {
    generation: 2,
    signals: structuredClone(DEFAULT_SIGNALS),
    cache: new Map([
      [
        complianceHash,
        {
          nodeId: "node-compliance",
          depHash: complianceHash,
          canonicalInputs: "",
          inputs: { constraints: DEFAULT_SIGNALS.constraints },
          output: "COMPLIANCE_OK",
          chunkCount: 8,
          durationMs: 10,
          cachedAt: "2026-12-01T00:00:00Z",
        },
      ],
    ]),
    nodeStates: {
      "node-outline": {
        nodeId: "node-outline",
        status: "streaming",
        output: "",
        depHash: outlineHash,
      },
      "node-compliance": {
        nodeId: "node-compliance",
        status: "completed",
        output: "COMPLIANCE_OK",
        depHash: complianceHash,
      },
      "node-final-draft": {
        nodeId: "node-final-draft",
        status: "idle",
        output: "",
        depHash: null,
      },
    },
    activeNodeIds: ["node-outline"],
  };

  const beforeSnapshot = JSON.stringify(prevState.signals);
  const plan = planRecompute(prevState, "topic", { topic: "Updated Edge Prompt Topic" });

  // Purity: input state untouched
  assert.equal(JSON.stringify(prevState.signals), beforeSnapshot);
  assert.equal(plan.generation, 3);
  assert.deepEqual(plan.dirtyNodes, ["node-outline", "node-final-draft"]);
  assert.deepEqual(plan.preservedNodes, ["node-compliance"]);
  assert.deepEqual(plan.abortTargets, ["node-outline"]);

  const stepOutline = plan.steps.find((s) => s.nodeId === "node-outline");
  const stepCompliance = plan.steps.find((s) => s.nodeId === "node-compliance");
  const stepFinal = plan.steps.find((s) => s.nodeId === "node-final-draft");

  assert.equal(stepOutline?.action, "recompute");
  assert.equal(stepOutline?.shouldAbortActive, true);
  assert.equal(stepCompliance?.action, "reuse-sibling");
  assert.equal(stepCompliance?.cachedOutput, "COMPLIANCE_OK");
  assert.equal(stepFinal?.action, "recompute");
  assert.equal(stepFinal?.reason, "upstream-dirty");
});

test("SignalDagScheduler reuses sibling subtrees and structuredClone cache across mutations", async () => {
  const executedCalls = [];
  const scheduler = new SignalDagScheduler({
    executor: async (nodeId, context) => {
      executedCalls.push({ nodeId, inputs: context.inputs });
      const text =
        nodeId === "node-outline"
          ? `OUTLINE(${context.inputs.topic}|${context.inputs.audience})`
          : nodeId === "node-compliance"
            ? `COMPLIANCE(${context.inputs.constraints})`
            : `FINAL(${context.inputs.outline}+${context.inputs.compliance})`;
      context.onChunk(text, { seq: 1, total: 1 });
      return { text, chunkCount: 1 };
    },
  });

  // 1. Cold run: all 3 nodes execute
  const cold = await scheduler.runAll();
  assert.equal(cold.superseded, false);
  assert.equal(cold.metrics.edgeRequests, 3);
  assert.equal(cold.metrics.cacheHits, 0);
  assert.equal(cold.metrics.abortedCount, 0);

  // 2. Mutate audience only -> node-compliance is untouched and reused via cacheHits++
  const afterAudience = await scheduler.updateSignal("audience", "security-reviewers");
  assert.equal(afterAudience.metrics.edgeRequests, 5);
  assert.equal(afterAudience.metrics.cacheHits, 1);
  assert.equal(afterAudience.results["node-compliance"]?.status, "cached");
  assert.equal(afterAudience.results["node-compliance"]?.fromCache, true);
  assert.match(afterAudience.results["node-final-draft"]?.output ?? "", /security-reviewers/);

  // 3. Revert audience back to original -> all 3 nodes hit cache with 0 new edgeRequests
  const reverted = await scheduler.updateSignal("audience", DEFAULT_SIGNALS.audience);
  assert.equal(reverted.metrics.edgeRequests, 5);
  assert.equal(reverted.metrics.cacheHits, 4); // +1 sibling compliance +1 outline +1 final-draft
  assert.equal(reverted.results["node-outline"]?.fromCache, true);
  assert.equal(reverted.results["node-final-draft"]?.fromCache, true);

  // 4. Verify structuredClone isolation on snapshot outputs
  const snap = scheduler.getSnapshot();
  snap.nodeStates["node-compliance"].output = "MUTATED_OUTSIDE";
  assert.notEqual(
    scheduler.getSnapshot().nodeStates["node-compliance"].output,
    "MUTATED_OUTSIDE"
  );
  assert.equal(executedCalls.filter((c) => c.nodeId === "node-compliance").length, 1);
});

test("SignalDagScheduler aborts superseded in-flight streams via AbortController on rapid edits", async () => {
  const abortEvents = [];
  const startedTopics = [];

  const scheduler = new SignalDagScheduler({
    executor: async (nodeId, context, signal) => {
      if (nodeId === "node-outline") {
        startedTopics.push(context.inputs.topic);
      }
      signal.addEventListener(
        "abort",
        () => {
          abortEvents.push({ nodeId, reason: signal.reason, topic: context.inputs.topic });
        },
        { once: true }
      );

      for (let i = 1; i <= 4; i += 1) {
        await abortableWait(35, signal);
        context.onChunk(`[${nodeId}:${i}]`, { seq: i, total: 4 });
      }

      if (nodeId === "node-outline") {
        return { text: `OUTLINE:${context.inputs.topic}`, chunkCount: 4 };
      }
      if (nodeId === "node-compliance") {
        return { text: `COMPLIANCE:${context.inputs.constraints}`, chunkCount: 4 };
      }
      return {
        text: `FINAL(${context.inputs.outline}|${context.inputs.compliance})`,
        chunkCount: 4,
      };
    },
  });

  // Initial cold settle so compliance is cached
  await scheduler.runAll();
  assert.equal(scheduler.getSnapshot().metrics.edgeRequests, 3);

  // Rapid multi-edit burst: 3 edits 30ms apart while node-outline takes ~140ms
  const p1 = scheduler.updateSignal("topic", "Burst Revision 1");
  await new Promise((r) => setTimeout(r, 30));
  const p2 = scheduler.updateSignal("topic", "Burst Revision 2");
  await new Promise((r) => setTimeout(r, 30));
  const p3 = scheduler.updateSignal("topic", "Burst Revision 3");

  const [r1, r2, r3] = await Promise.all([p1, p2, p3]);
  assert.equal(r1.superseded, true);
  assert.equal(r2.superseded, true);
  assert.equal(r3.superseded, false);

  const finalSnap = scheduler.getSnapshot();
  assert.ok(finalSnap.metrics.abortedCount >= 2, `Expected >=2 aborts, got ${finalSnap.metrics.abortedCount}`);
  assert.equal(abortEvents.length, 2);
  assert.ok(abortEvents.every((ev) => ev.reason === "superseded"));
  assert.equal(finalSnap.nodeStates["node-outline"].output, "OUTLINE:Burst Revision 3");
  assert.equal(finalSnap.nodeStates["node-compliance"].status, "cached");
  assert.match(finalSnap.nodeStates["node-final-draft"].output, /Burst Revision 3/);
  assert.deepEqual(startedTopics.slice(-3), [
    "Burst Revision 1",
    "Burst Revision 2",
    "Burst Revision 3",
  ]);
});

test("scheduler.runNode caches by dependency hash and aborts concurrent direct invocations", async () => {
  const scheduler = new SignalDagScheduler({
    executor: async (nodeId, context, signal) => {
      await abortableWait(50, signal);
      return `${nodeId}:${context.inputs.topic}`;
    },
  });

  const slowFirst = scheduler.runNode("node-outline", {
    topic: "First Direct",
    audience: "browser-engineers",
  });
  await new Promise((r) => setTimeout(r, 15));
  const second = scheduler.runNode("node-outline", {
    topic: "Second Direct",
    audience: "browser-engineers",
  });

  const [firstRes, secondRes] = await Promise.all([slowFirst, second]);
  assert.equal(firstRes.status, "aborted");
  assert.equal(firstRes.reason, "superseded");
  assert.equal(secondRes.status, "completed");
  assert.equal(secondRes.fromCache, false);

  const cachedReplay = await scheduler.runNode("node-outline", {
    topic: "Second Direct",
    audience: "browser-engineers",
  });
  assert.equal(cachedReplay.status, "cached");
  assert.equal(cachedReplay.fromCache, true);
  assert.equal(cachedReplay.output, "node-outline:Second Direct");
});

test("Worker serves GET / with frame-ancestors CSP and streams POST /api/stream-step with abort teardown", async () => {
  const mockEnv = {
    ASSETS: {
      fetch: async () =>
        new Response("<!doctype html><html><body>ok</body></html>", {
          status: 200,
          headers: { "Content-Type": "text/html" },
        }),
    },
  };

  // 1. GET / and /index.html CSP + Cache-Control + no X-Frame-Options check
  const docRes = await worker.fetch(new Request("https://example.workers.dev/"), mockEnv);
  assert.equal(docRes.status, 200);
  const csp = docRes.headers.get("Content-Security-Policy") ?? "";
  assert.match(csp, /frame-ancestors 'self' https:\/\/aifoc\.us https:\/\/\*\.aifoc\.us http:\/\/localhost:\* http:\/\/127\.0\.0\.1:\*/);
  assert.match(csp, /script-src 'self'/);
  assert.equal(docRes.headers.get("Cache-Control"), "no-cache");
  assert.equal(docRes.headers.get("X-Frame-Options"), null);

  // 1b. Static assets receive Cache-Control: no-cache and nosniff
  for (const assetPath of [
    "/index.html",
    "/styles.css",
    "/app.js",
    "/lib/signal-dag.js",
    "/lib/syntax-highlight.js",
  ]) {
    const assetRes = await worker.fetch(
      new Request(`https://example.workers.dev${assetPath}`),
      mockEnv
    );
    assert.equal(assetRes.status, 200, `Expected 200 for ${assetPath}`);
    assert.equal(
      assetRes.headers.get("Cache-Control"),
      "no-cache",
      `Expected Cache-Control: no-cache for ${assetPath}`
    );
    assert.equal(assetRes.headers.get("X-Frame-Options"), null);
    assert.equal(assetRes.headers.get("X-Content-Type-Options"), "nosniff");
  }

  // 2. GET /api/health
  const healthRes = await worker.fetch(
    new Request("https://example.workers.dev/api/health"),
    mockEnv
  );
  assert.equal(healthRes.status, 200);
  const healthJson = await healthRes.json();
  assert.equal(healthJson.ok, true);
  assert.deepEqual(healthJson.nodes, ["node-outline", "node-compliance", "node-final-draft"]);

  // 3. POST /api/stream-step streams 8 NDJSON chunks over ReadableStream
  const streamRes = await worker.fetch(
    new Request("https://example.workers.dev/api/stream-step", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        nodeId: "node-compliance",
        inputs: { constraints: "strict-csp-zero-innerhtml" },
        depHash: "deadbeef12345678",
        chunkDelayMs: 5,
      }),
    }),
    mockEnv
  );
  assert.equal(streamRes.status, 200);
  assert.match(streamRes.headers.get("Content-Type") ?? "", /application\/x-ndjson/);
  const fullNdjson = await streamRes.text();
  const lines = fullNdjson
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line));
  assert.equal(lines.length, 8);
  assert.equal(lines[0].seq, 1);
  assert.equal(lines[7].seq, 8);
  assert.equal(lines[7].done, true);
  assert.match(lines.map((l) => l.delta).join(""), /strict-csp-zero-innerhtml/);

  // 4. POST /api/stream-step stops immediately when request.signal aborts mid-stream
  const controller = new AbortController();
  const abortedRes = await worker.fetch(
    new Request("https://example.workers.dev/api/stream-step", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        nodeId: "node-outline",
        inputs: { topic: "Abort Test", audience: "edge-architects" },
        chunkDelayMs: 25,
      }),
      signal: controller.signal,
    }),
    mockEnv
  );

  const reader = abortedRes.body.getReader();
  const decoder = new TextDecoder();
  let partialBuffer = "";
  let chunksSeen = 0;

  while (true) {
    const { value, done } = await reader.read();
    if (done) break;
    partialBuffer += decoder.decode(value, { stream: true });
    chunksSeen = partialBuffer.trim().split("\n").filter(Boolean).length;
    if (chunksSeen >= 2 && !controller.signal.aborted) {
      controller.abort("superseded");
    }
  }
  assert.ok(chunksSeen >= 2 && chunksSeen < 8, `Expected partial abort (<8 chunks), got ${chunksSeen}`);

  // 5. POST /api/stream-step rejects invalid nodeId with 400
  const badRes = await worker.fetch(
    new Request("https://example.workers.dev/api/stream-step", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ nodeId: "unknown-node", inputs: {} }),
    }),
    mockEnv
  );
  assert.equal(badRes.status, 400);
});
