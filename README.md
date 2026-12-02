# reactive-dom-signals-for-prompts

> **Consolidated:** This baseline prototype has been consolidated into [/labs/reactive-prompts/reactive-prompt-cells/](https://aifoc.us/labs/reactive-prompts/reactive-prompt-cells/) (`https://reactive-prompt-cells.kinlan-test.workers.dev`).

Signal-driven 6-node DAG dependency scheduler (3 source signals, 3 compute nodes) linking DOM `MutationObserver` events to memoized edge `ReadableStream` execution and `AbortController` cancellation on Cloudflare Workers.

## Architecture

- **`public/lib/signal-dag.js`** (+ `signal-dag.d.ts`):
  - 6-node `DAG_SPEC`:
    - Source signals (3): `topic` (bound to `#topic-surface` via `MutationObserver`), `audience`, `constraints`.
    - Derived compute nodes (3):
      - `node-outline`: depends on `[topic, audience]`.
      - `node-compliance`: depends on `[constraints]` only (invariant to `topic` and `audience` edits).
      - `node-final-draft`: depends on `[node-outline, node-compliance]`.
  - `planRecompute(prevState, changedKey, newValues)`: pure topological planner calculating dirty nodes, untouched sibling reuse, planned cache hits, and active stream abort targets.
  - `SignalDagScheduler`: manages `structuredClone` memoization keyed by canonical dependency hash, resolves planned `cache-hit`/`reuse-sibling` steps inline, detects downstream output `early-cutoff`, invokes `AbortController.abort("superseded")` on dirty in-flight streams, and coordinates `runNode(...)` execution.
  - `readNdjsonStream` & `createFetchStepExecutor`: shared NDJSON `ReadableStream` consumer used by both client UI and scheduler defaults.
  - `runNaiveVsControlledComparison` & `runAbortStorm`: live side-by-side uncancelled `fetch()` vs. controlled `AbortController` DAG baseline comparator and 20-edit / 300ms abort-storm torture harness.
- **`src/worker.ts`** & **`src/step-generator.ts`**:
  - `GET /`: serves `public/index.html` with `Content-Security-Policy` (`script-src 'self'`, `frame-ancestors 'self' https://aifoc.us https://*.aifoc.us http://localhost:* http://127.0.0.1:*`).
  - `POST /api/stream-step`: streams 8 deterministic NDJSON chunks over a `ReadableStream` (`90ms/chunk` default) and terminates immediately on `request.signal` abort or stream cancel.
- **`public/index.html`**, **`public/styles.css`**, **`public/app.js`**:
  - Zero `innerHTML` DOM updates.
  - Responsive HTML/CSS `@container arch-diagram` 6-node DAG state visualization (`idle`, `streaming`, `cached`, `aborted`, `completed`, `error`).
  - Light/dark color tokens (`color-scheme: light dark`, `light-dark()` with `@media (prefers-color-scheme: dark)` fallback) and `?embed=1` compact mode with rAF-throttled `ResizeObserver` `aifocus:lab-height` `postMessage` bridge.
  - Native `<details name="wire">` Execution Timeline, Memoization Cache Snapshot, and `planRecompute()` inspector.

## Development & Verification

```sh
npm run typecheck
npm test
npm run check
```
