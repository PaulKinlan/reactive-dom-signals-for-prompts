import type { ComputeNodeId } from "../public/lib/signal-dag.js";

export interface StreamStepPayload {
  nodeId: ComputeNodeId;
  inputs: Record<string, string>;
  depHash?: string;
  generation?: number;
  chunkDelayMs?: number;
}

const AUDIENCE_PROFILES: Record<string, { focus: string; artifact: string }> = {
  "browser-engineers": {
    focus: "DOM mutation scheduling, microtask batching, and AbortSignal propagation",
    artifact: "DOM-to-Worker streaming state diagram",
  },
  "edge-architects": {
    focus: "isolate CPU bounds, ReadableStream backpressure, and cache-key granularity",
    artifact: "edge fan-out topology and cancellation budget",
  },
  "security-reviewers": {
    focus: "CSP directives, zero-innerHTML DOM construction, and strict origin framing",
    artifact: "XSS surface checklist and stream origin boundary",
  },
  "standards-editors": {
    focus: "WHATWG Streams cancellation semantics and DOM MutationObserver timing",
    artifact: "normative lifecycle specification excerpt",
  },
};

const CONSTRAINT_POLICIES: Record<string, string[]> = {
  "strict-csp-zero-innerhtml": [
    "DOM writes use createElement/createTextNode/textContent only; innerHTML is prohibited.",
    "Response headers emit Content-Security-Policy with explicit script-src 'self' and frame-ancestors.",
    "Inline event attributes are banned; listeners attach via addEventListener.",
    "Server inputs normalize as untrusted UTF-8 text nodes prior to rendering.",
  ],
  "edge-latency-budget-150ms": [
    "Time-to-first-byte stays under 150ms by flushing chunk 1 immediately or within one timer tick.",
    "Each downstream node streams NDJSON frames so partial progress renders before completion.",
    "Superseded requests invoke AbortController.abort('superseded') to release edge sockets.",
    "Unchanged sibling subgraphs resolve synchronously in 0ms from structuredClone memo cache.",
  ],
  "deterministic-replay-only": [
    "Dependency hash encodes sorted canonical JSON over exact upstream node inputs.",
    "Cache entries duplicate values through structuredClone to prevent shared reference mutation.",
    "Identical signal tuples replay identical 8-chunk payloads across Worker isolates.",
    "Wave generation counter drops late chunks from superseded execution frames.",
  ],
  "wcag-aa-no-motion": [
    "All live status badges satisfy >= 4.5:1 text contrast on warm archival paper and #18181b dark panes.",
    "SVG DAG animations disable automatically when prefers-reduced-motion: reduce matches.",
    "Scrollable log and code <pre> regions carry tabindex='0' for keyboard scrolling.",
    "Interactive disclosures use native <details name='wire'> with full keyboard semantics.",
  ],
};

function sanitizeSingleLine(value: string, fallback: string, maxLen = 140): string {
  const cleaned = value.replace(/\s+/g, " ").trim();
  if (!cleaned) return fallback;
  return cleaned.length > maxLen ? `${cleaned.slice(0, maxLen - 3)}...` : cleaned;
}

/**
 * Produces 8 deterministic chunks for a compute node using only its declared DAG inputs.
 */
export function buildDeterministicStepChunks(
  nodeId: ComputeNodeId,
  inputs: Record<string, string>
): string[] {
  if (nodeId === "node-outline") {
    const topic = sanitizeSingleLine(inputs.topic ?? "", "Reactive DOM prompt pipeline");
    const audienceKey = sanitizeSingleLine(inputs.audience ?? "browser-engineers", "browser-engineers", 48);
    const profile = AUDIENCE_PROFILES[audienceKey] ?? {
      focus: "reactive dependency invalidation and stream abort propagation",
      artifact: "technical architecture note",
    };

    return [
      `## Outline: ${topic}\n`,
      `Target Reader: ${audienceKey} (${profile.focus})\n\n`,
      `1. Signal Capture\n   - Observe DOM changes via MutationObserver (characterData, childList, subtree).\n`,
      `   - Normalize topic text: "${topic}".\n`,
      `2. Dependency Resolution\n   - Dirty path for topic/audience edit: [node-outline -> node-final-draft].\n`,
      `   - Sibling node-compliance stays invariant and serves from structuredClone cache.\n`,
      `3. Stream Lifecycle\n   - Abort active fetch via AbortController.abort("superseded") on mid-flight edits.\n`,
      `4. Deliverable Format\n   - Produce ${profile.artifact} joined with verified compliance constraints.\n`,
    ];
  }

  if (nodeId === "node-compliance") {
    const constraintKey = sanitizeSingleLine(
      inputs.constraints ?? "strict-csp-zero-innerhtml",
      "strict-csp-zero-innerhtml",
      64
    );
    const rules = CONSTRAINT_POLICIES[constraintKey] ?? CONSTRAINT_POLICIES["strict-csp-zero-innerhtml"];

    return [
      `## Policy Profile: ${constraintKey}\n`,
      `Scope: Invariant to topic & audience edits.\n\n`,
      `[Rule 1] ${rules[0]}\n`,
      `[Rule 2] ${rules[1]}\n`,
      `[Rule 3] ${rules[2]}\n`,
      `[Rule 4] ${rules[3]}\n`,
      `Verification: Hash computed solely over constraints="${constraintKey}".\n`,
      `Status: Ready for downstream join in node-final-draft.\n`,
    ];
  }

  // node-final-draft depends ONLY on [node-outline, node-compliance]
  const outlineLines = (inputs.outline ?? "").split("\n").filter((line) => line.trim().length > 0);
  const complianceLines = (inputs.compliance ?? "").split("\n").filter((line) => line.trim().length > 0);
  const topicHeading = outlineLines[0]?.replace(/^## Outline:\s*/, "") || "Prompt Pipeline";
  const targetLine = outlineLines[1] || "Target Reader: browser-engineers";
  const policyHeading = complianceLines[0]?.replace(/^## Policy Profile:\s*/, "") || "strict-csp-zero-innerhtml";
  const rule1 = complianceLines[2] || "[Rule 1] Verified DOM boundary";
  const rule2 = complianceLines[3] || "[Rule 2] Verified transport headers";

  return [
    `# Synthesis: ${topicHeading}\n`,
    `${targetLine} | Policy: ${policyHeading}\n\n`,
    `### Execution Plan\n`,
    `- Upstream outline integrated (${outlineLines.length} lines, ${inputs.outline?.length ?? 0} chars).\n`,
    `- Upstream compliance merged (${complianceLines.length} lines, ${inputs.compliance?.length ?? 0} chars).\n`,
    `### Enforced Runtime Guardrails\n`,
    `- ${rule1}\n- ${rule2}\n`,
    `### Readiness Verdict\n- Pipeline synchronized: 0 stale fragments, deterministic DAG join verified.\n`,
  ];
}
