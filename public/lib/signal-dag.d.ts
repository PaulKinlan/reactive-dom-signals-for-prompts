export type SignalKey = "topic" | "audience" | "constraints";
export type ComputeNodeId = "node-outline" | "node-compliance" | "node-final-draft";
export type DagNodeId = SignalKey | ComputeNodeId;
export type NodeStatus = "idle" | "streaming" | "cached" | "aborted" | "completed" | "error";

export interface SignalValues {
  topic: string;
  audience: string;
  constraints: string;
}

export interface NodeSpec {
  id: DagNodeId;
  kind: "signal" | "compute";
  deps: readonly DagNodeId[];
  label: string;
}

export interface NodeSnapshot {
  nodeId: ComputeNodeId;
  status: NodeStatus;
  output: string;
  partialText: string;
  chunkCount: number;
  totalChunks: number;
  depHash: string | null;
  durationMs: number;
  generation: number;
  error: string | null;
}

export interface CacheEntry {
  nodeId: ComputeNodeId;
  depHash: string;
  canonicalInputs: string;
  inputs: Record<string, string>;
  output: string;
  chunkCount: number;
  durationMs: number;
  cachedAt: string;
}

export interface PlanStateInput {
  generation?: number;
  signals: SignalValues;
  cache?: Map<string, CacheEntry> | Record<string, CacheEntry>;
  nodeStates?: Partial<Record<ComputeNodeId, Partial<NodeSnapshot>>>;
  activeNodeIds?: Iterable<ComputeNodeId>;
}

export type PlanStepAction =
  | "recompute"
  | "cache-hit"
  | "reuse-sibling"
  | "await-inflight";

export interface PlanStep {
  nodeId: ComputeNodeId;
  deps: readonly DagNodeId[];
  action: PlanStepAction;
  depHash: string | null;
  shouldAbortActive: boolean;
  cachedOutput: string | null;
  cachedChunkCount?: number;
  reason: string;
}

export interface RecomputePlan {
  generation: number;
  changedKey: SignalKey | "all" | null;
  nextSignals: SignalValues;
  dirtyNodes: ComputeNodeId[];
  preservedNodes: ComputeNodeId[];
  abortTargets: ComputeNodeId[];
  steps: PlanStep[];
}

export interface ExecutorContext {
  nodeId: ComputeNodeId;
  inputs: Record<string, string>;
  depHash: string;
  generation: number;
  chunkDelayMs?: number;
  onChunk: (chunkText: string, meta?: { seq?: number; total?: number; elapsedMs?: number }) => void;
}

export type StepExecutor = (
  nodeId: ComputeNodeId,
  context: ExecutorContext,
  signal: AbortSignal
) => Promise<string | { text: string; chunkCount?: number }>;

export interface NdjsonFrame {
  seq?: number;
  total?: number;
  nodeId?: string;
  depHash?: string | null;
  generation?: number | null;
  elapsedMs?: number;
  delta?: string;
  done?: boolean;
}

export interface FetchExecutorRequestInfo {
  nodeId: ComputeNodeId;
  depHash: string;
  generation: number;
  chunkDelayMs: number;
}

export interface FetchExecutorOptions {
  endpoint?: string;
  chunkDelayMs?: number;
  getChunkDelayMs?: (nodeId: ComputeNodeId, context: ExecutorContext) => number;
  onRequest?: (info: FetchExecutorRequestInfo) => void;
  onResponse?: (response: Response, info: FetchExecutorRequestInfo) => void;
  fetchImpl?: typeof fetch;
}

export interface SchedulerMetrics {
  abortedCount: number;
  cacheHits: number;
  edgeRequests: number;
  cacheSize: number;
  generation: number;
}

export interface SchedulerSnapshot {
  signals: SignalValues;
  nodeStates: Record<ComputeNodeId, NodeSnapshot>;
  metrics: SchedulerMetrics;
  cacheEntries: Array<{
    depHash: string;
    nodeId: ComputeNodeId;
    inputs: Record<string, string>;
    outputLength: number;
    cachedAt: string;
  }>;
  lastPlan: RecomputePlan | null;
}

export interface SchedulerEvent {
  type:
    | "signal-changed"
    | "plan-created"
    | "node-aborted"
    | "node-cache-hit"
    | "node-started"
    | "node-chunk"
    | "node-completed"
    | "node-error"
    | "pipeline-settled";
  timestamp: string;
  generation: number;
  nodeId?: DagNodeId;
  changedKey?: SignalKey | "all";
  depHash?: string | null;
  reason?: string;
  seq?: number;
  total?: number;
  durationMs?: number;
  chunkText?: string;
  output?: string;
  error?: string;
  plan?: RecomputePlan;
  metrics: SchedulerMetrics;
}

export interface RunNodeResult {
  nodeId: ComputeNodeId;
  status: "completed" | "cached" | "aborted" | "error";
  depHash: string;
  output: string;
  fromCache: boolean;
  reason?: string;
  durationMs: number;
}

export interface WaveResult {
  generation: number;
  superseded: boolean;
  plan: RecomputePlan;
  results: Partial<Record<ComputeNodeId, RunNodeResult>>;
  metrics: SchedulerMetrics;
}

export interface SignalDagSchedulerOptions {
  initialSignals?: Partial<SignalValues>;
  executor?: StepExecutor;
  onEvent?: (event: SchedulerEvent) => void;
}

export interface RaceRevision {
  rev: number;
  topic: string;
  delayOffsetMs: number;
  chunkDelayMs: number;
}

export interface RaceWriteRecord {
  rev: number;
  topic: string;
  writtenAtMs: number;
  stale: boolean;
  expectedRev: number;
  outputPreview: string;
}

export interface RaceModeSummary {
  mode: "naive" | "controlled";
  requestsStarted: number;
  abortsIssued: number;
  completedCount: number;
  staleWrites: number;
  finalRev: number | null;
  expectedRev: number;
  finalOutput: string;
  domCorrupted: boolean;
  writes: RaceWriteRecord[];
}

export interface RaceComparisonOptions {
  revisions?: RaceRevision[];
  audience?: string;
  constraints?: string;
  executor?: StepExecutor;
  onNaiveUpdate?: (summary: RaceModeSummary) => void;
  onControlledUpdate?: (summary: RaceModeSummary) => void;
  signal?: AbortSignal;
}

export interface RaceComparisonResult {
  revisions: RaceRevision[];
  naive: RaceModeSummary;
  controlled: RaceModeSummary;
  staleWritesAvoided: number;
  durationMs: number;
}

export interface AbortStormOptions {
  count?: number;
  windowMs?: number;
  maxChunkDelayMs?: number;
  minChunkDelayMs?: number;
  audience?: string;
  constraints?: string;
  executor?: StepExecutor;
  onNaiveUpdate?: (summary: RaceModeSummary) => void;
  onControlledUpdate?: (summary: RaceModeSummary) => void;
  signal?: AbortSignal;
}

export const SIGNAL_KEYS: readonly SignalKey[];
export const COMPUTE_ORDER: readonly ComputeNodeId[];
export const DAG_SPEC: Record<DagNodeId, NodeSpec>;
export const DEFAULT_SIGNALS: SignalValues;
export const DEFAULT_INVERTED_RACE_REVISIONS: readonly RaceRevision[];

export function canonicalJson(value: unknown): string;
export function computeDependencyHash(nodeId: ComputeNodeId, inputs: Record<string, string>): string;
export function getDirtyComputeNodes(changedKey: SignalKey | "all" | null | undefined): ComputeNodeId[];
export function buildNodeInputs(
  nodeId: ComputeNodeId,
  signals: SignalValues,
  nodeOutputs: Partial<Record<ComputeNodeId, string>>
): Record<string, string>;
export function planRecompute(
  prevState: PlanStateInput,
  changedKey: SignalKey | "all" | null,
  newValues?: Partial<SignalValues>
): RecomputePlan;
export function readNdjsonStream(
  body: ReadableStream<Uint8Array>,
  onFrame: (frame: NdjsonFrame) => void
): Promise<void>;
export function createFetchStepExecutor(options?: FetchExecutorOptions): StepExecutor;
export function buildAbortStormRevisions(options?: {
  count?: number;
  windowMs?: number;
  maxChunkDelayMs?: number;
  minChunkDelayMs?: number;
}): RaceRevision[];
export function runNaiveVsControlledComparison(
  options?: RaceComparisonOptions
): Promise<RaceComparisonResult>;
export function runAbortStorm(options?: AbortStormOptions): Promise<RaceComparisonResult>;

export class SignalDagScheduler {
  constructor(options?: SignalDagSchedulerOptions);
  getSnapshot(): SchedulerSnapshot;
  getSignal(key: SignalKey): string;
  reset(options?: { clearCache?: boolean; resetCounters?: boolean }): SchedulerSnapshot;
  updateSignal(key: SignalKey, value: string): Promise<WaveResult>;
  updateSignals(changedKey: SignalKey | "all", newValues: Partial<SignalValues>): Promise<WaveResult>;
  runAll(options?: { bypassCache?: boolean }): Promise<WaveResult>;
  runNode(
    nodeId: ComputeNodeId,
    inputs: Record<string, string>,
    options?: {
      generation?: number;
      bypassCache?: boolean;
      signal?: AbortSignal;
      chunkDelayMs?: number;
      cacheHitReason?: string;
    }
  ): Promise<RunNodeResult>;
  abortAll(reason?: string): number;
}
