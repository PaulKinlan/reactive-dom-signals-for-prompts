# reactive-dom-signals-for-prompts

Signal-driven DAG dependency scheduler linking DOM `MutationObserver` events to memoized edge `ReadableStream` execution and `AbortController` cancellation on Cloudflare Workers.

## Architecture

- **`public/lib/signal-dag.js`** (+ `signal-dag.d.ts`):
  - Source signals: `topic` (bound to `#topic-surface` via `MutationObserver`), `audience`, `constraints`.
  - Derived compute nodes:
    - `node-outline`: depends on `[topic, audience]`.
    - `node-compliance`: depends on `[constraints]` only (invariant to `topic` and `audience` edits).
    - `node-final-draft`: depends on `[node-outline, node-compliance]`.
  - `planRecompute(prevState, changedKey, newValues)`: pure topological planner calculating dirty nodes, untouched sibling reuse, and active stream abort targets.
  - `SignalDagScheduler`: manages `structuredClone` memoization keyed by canonical dependency hash, invokes `AbortController.abort("superseded")` on dirty in-flight streams, and coordinates `runNode(...)` execution.
- **`src/worker.ts`** & **`src/step-generator.ts`**:
  - `GET /`: serves `public/index.html` with `Content-Security-Policy` (`script-src 'self'`, `frame-ancestors 'self' https://aifoc.us https://*.aifoc.us http://localhost:* http://127.0.0.1:*`).
  - `POST /api/stream-step`: streams 8 deterministic NDJSON chunks over a `ReadableStream` (`90ms/chunk` default) and terminates immediately on `request.signal` abort or stream cancel.
- **`public/index.html`**, **`public/styles.css`**, **`public/app.js`**:
  - Zero `innerHTML` DOM updates.
  - Inline SVG DAG state visualization (`idle`, `streaming`, `cached`, `aborted`, `completed`).
  - Native `<details name="wire">` Execution Timeline, Memoization Cache Snapshot, and `planRecompute()` inspector.

## Development & Verification

```sh
npm install
npm run types
npm run check
```
