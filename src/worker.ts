import type { ComputeNodeId } from "../public/lib/signal-dag.js";
import { buildDeterministicStepChunks, type StreamStepPayload } from "./step-generator.ts";

const VALID_NODES = new Set<ComputeNodeId>([
  "node-outline",
  "node-compliance",
  "node-final-draft",
]);

const CONTENT_SECURITY_POLICY = [
  "default-src 'self'",
  "script-src 'self'",
  "style-src 'self' https://fonts.googleapis.com",
  "font-src 'self' https://fonts.gstatic.com",
  "img-src 'self' data:",
  "connect-src 'self'",
  "object-src 'none'",
  "base-uri 'self'",
  "form-action 'self'",
  "frame-ancestors 'self' https://aifoc.us https://*.aifoc.us http://localhost:* http://127.0.0.1:*",
].join("; ");

function buildSecurityHeaders(extra: Record<string, string> = {}): Headers {
  const headers = new Headers(extra);
  headers.set("Content-Security-Policy", CONTENT_SECURITY_POLICY);
  headers.set("X-Content-Type-Options", "nosniff");
  headers.set("Referrer-Policy", "strict-origin-when-cross-origin");
  headers.set("Permissions-Policy", "camera=(), microphone=(), geolocation=()");
  return headers;
}

function isComputeNodeId(value: unknown): value is ComputeNodeId {
  return typeof value === "string" && VALID_NODES.has(value as ComputeNodeId);
}

function normalizeInputs(raw: unknown): Record<string, string> {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    return {};
  }
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(raw as Record<string, unknown>)) {
    if (typeof v === "string") {
      out[k] = v;
    } else if (v !== undefined && v !== null) {
      out[k] = String(v);
    }
  }
  return out;
}

/**
 * Creates an abort-aware NDJSON ReadableStream for /api/stream-step.
 */
export function createStepStreamResponse(
  payload: StreamStepPayload,
  signal?: AbortSignal
): Response {
  const chunks = buildDeterministicStepChunks(payload.nodeId, payload.inputs);
  const rawDelay = payload.chunkDelayMs;
  const chunkDelayMs =
    typeof rawDelay === "number" && Number.isFinite(rawDelay)
      ? Math.max(0, Math.min(500, Math.floor(rawDelay)))
      : 90;
  const encoder = new TextEncoder();
  const startedAt = Date.now();

  let cancelled = false;
  let timerId: ReturnType<typeof setTimeout> | null = null;
  let resolveSleep: (() => void) | null = null;
  let chunksSent = 0;

  const stopSleep = () => {
    if (timerId !== null) {
      clearTimeout(timerId);
      timerId = null;
    }
    if (resolveSleep) {
      const done = resolveSleep;
      resolveSleep = null;
      done();
    }
  };

  const waitAbortable = (ms: number): Promise<void> => {
    if (ms <= 0 || cancelled || signal?.aborted) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      resolveSleep = resolve;
      timerId = setTimeout(() => {
        timerId = null;
        if (resolveSleep) {
          const done = resolveSleep;
          resolveSleep = null;
          done();
        }
      }, ms);
    });
  };

  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      const teardown = (reason: string) => {
        if (cancelled) return;
        cancelled = true;
        stopSleep();
        console.log(
          JSON.stringify({
            event: "stream_aborted",
            nodeId: payload.nodeId,
            depHash: payload.depHash ?? null,
            generation: payload.generation ?? null,
            chunksSent,
            reason,
          })
        );
        try {
          controller.close();
        } catch {
          // Stream may already be closed or cancelled by client disconnect.
        }
      };

      const onSignalAbort = () => {
        const reason =
          signal?.reason !== undefined ? String(signal.reason) : "request_aborted";
        teardown(reason);
      };

      if (signal?.aborted) {
        onSignalAbort();
        return;
      }

      signal?.addEventListener("abort", onSignalAbort, { once: true });

      void (async () => {
        try {
          for (let i = 0; i < chunks.length; i += 1) {
            if (cancelled || signal?.aborted) {
              break;
            }

            await waitAbortable(chunkDelayMs);

            if (cancelled || signal?.aborted) {
              break;
            }

            const line = `${JSON.stringify({
              seq: i + 1,
              total: chunks.length,
              nodeId: payload.nodeId,
              depHash: payload.depHash ?? null,
              generation: payload.generation ?? null,
              elapsedMs: Date.now() - startedAt,
              delta: chunks[i],
              done: i === chunks.length - 1,
            })}\n`;

            try {
              controller.enqueue(encoder.encode(line));
              chunksSent += 1;
            } catch {
              cancelled = true;
              break;
            }
          }

          if (!cancelled && !signal?.aborted) {
            console.log(
              JSON.stringify({
                event: "stream_completed",
                nodeId: payload.nodeId,
                depHash: payload.depHash ?? null,
                generation: payload.generation ?? null,
                chunksSent,
                durationMs: Date.now() - startedAt,
              })
            );
            try {
              controller.close();
            } catch {
              // Ignore if already closed.
            }
          }
        } finally {
          signal?.removeEventListener("abort", onSignalAbort);
          stopSleep();
        }
      })();
    },
    cancel(reason) {
      if (!cancelled) {
        cancelled = true;
        stopSleep();
        console.log(
          JSON.stringify({
            event: "stream_cancelled",
            nodeId: payload.nodeId,
            depHash: payload.depHash ?? null,
            generation: payload.generation ?? null,
            chunksSent,
            reason: reason !== undefined ? String(reason) : "consumer_cancelled",
          })
        );
      }
    },
  });

  const headers = buildSecurityHeaders({
    "Content-Type": "application/x-ndjson; charset=utf-8",
    "Cache-Control": "no-store",
    "X-Accel-Buffering": "no",
    "X-Stream-Node": payload.nodeId,
    "X-Stream-Chunks": String(chunks.length),
  });

  return new Response(stream, { status: 200, headers });
}

async function handleStreamStep(request: Request): Promise<Response> {
  if (request.method !== "POST") {
    return Response.json(
      { error: "Method not allowed. Use POST /api/stream-step." },
      { status: 405, headers: buildSecurityHeaders({ Allow: "POST" }) }
    );
  }

  let body: Record<string, unknown>;
  try {
    const parsed: unknown = await request.json();
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      return Response.json(
        { error: "Request body must be a JSON object." },
        { status: 400, headers: buildSecurityHeaders() }
      );
    }
    body = parsed as Record<string, unknown>;
  } catch {
    return Response.json(
      { error: "Invalid JSON request body." },
      { status: 400, headers: buildSecurityHeaders() }
    );
  }

  if (!isComputeNodeId(body.nodeId)) {
    return Response.json(
      {
        error: "Invalid nodeId. Expected node-outline, node-compliance, or node-final-draft.",
      },
      { status: 400, headers: buildSecurityHeaders() }
    );
  }

  const payload: StreamStepPayload = {
    nodeId: body.nodeId,
    inputs: normalizeInputs(body.inputs),
    depHash: typeof body.depHash === "string" ? body.depHash : undefined,
    generation: typeof body.generation === "number" ? body.generation : undefined,
    chunkDelayMs: typeof body.chunkDelayMs === "number" ? body.chunkDelayMs : undefined,
  };

  return createStepStreamResponse(payload, request.signal);
}

async function serveDocument(request: Request, env: Env): Promise<Response> {
  const assetUrl = new URL("/index.html", request.url);
  const assetResponse = await env.ASSETS.fetch(new Request(assetUrl, { method: request.method }));
  const headers = buildSecurityHeaders();
  assetResponse.headers.forEach((value, key) => {
    const lower = key.toLowerCase();
    if (lower !== "content-security-policy" && lower !== "x-frame-options") {
      headers.set(key, value);
    }
  });
  headers.set("Content-Type", "text/html; charset=utf-8");
  headers.set("Cache-Control", "no-cache");

  return new Response(request.method === "HEAD" ? null : assetResponse.body, {
    status: assetResponse.status,
    statusText: assetResponse.statusText,
    headers,
  });
}

async function serveStaticAsset(request: Request, env: Env, pathname: string): Promise<Response> {
  const assetResponse = await env.ASSETS.fetch(request);
  const headers = new Headers(assetResponse.headers);
  headers.delete("X-Frame-Options");
  headers.set("X-Content-Type-Options", "nosniff");
  headers.set("Referrer-Policy", "strict-origin-when-cross-origin");
  headers.set("Permissions-Policy", "camera=(), microphone=(), geolocation=()");
  if (
    pathname === "/styles.css" ||
    pathname === "/app.js" ||
    pathname.startsWith("/lib/")
  ) {
    headers.set("Cache-Control", "no-cache");
  }

  return new Response(request.method === "HEAD" ? null : assetResponse.body, {
    status: assetResponse.status,
    statusText: assetResponse.statusText,
    headers,
  });
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);

    try {
      if (url.pathname === "/api/stream-step") {
        return await handleStreamStep(request);
      }

      if (url.pathname === "/api/health") {
        return Response.json(
          {
            ok: true,
            service: "reactive-dom-signals-for-prompts",
            nodes: ["node-outline", "node-compliance", "node-final-draft"],
            signals: ["topic", "audience", "constraints"],
          },
          { headers: buildSecurityHeaders({ "Cache-Control": "no-store" }) }
        );
      }

      if (url.pathname.startsWith("/api/")) {
        return Response.json(
          { error: `Unknown API route: ${url.pathname}` },
          { status: 404, headers: buildSecurityHeaders() }
        );
      }

      if (url.pathname === "/" || url.pathname === "/index.html") {
        return await serveDocument(request, env);
      }

      return await serveStaticAsset(request, env, url.pathname);
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      console.error(JSON.stringify({ event: "worker_error", path: url.pathname, error: message }));
      return Response.json(
        { error: "Internal server error" },
        { status: 500, headers: buildSecurityHeaders() }
      );
    }
  },
} satisfies ExportedHandler<Env>;
