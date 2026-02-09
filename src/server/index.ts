import * as http from "node:http";
import * as crypto from "node:crypto";
import { LogPipeline } from "../pipeline/pipeline.js";
import { LogStore } from "../store/log-store.js";
import type { LogEntry, ProcessedLogEntry, ServerConfig } from "../types.js";

const config: ServerConfig = {
  port: parseInt(process.env["PORT"] || "3000", 10),
  host: process.env["HOST"] || "0.0.0.0",
  maxClients: parseInt(process.env["MAX_CLIENTS"] || "100", 10),
  heartbeatIntervalMs: parseInt(
    process.env["HEARTBEAT_MS"] || "15000",
    10,
  ),
};

// Core components
const pipeline = new LogPipeline({
  bufferSize: 5000,
  flushIntervalMs: 50,
  backpressureThreshold: 4000,
});
const store = new LogStore(50000);

// SSE client tracking
interface SSEClient {
  id: string;
  res: http.ServerResponse;
  filter?: { level?: string; source?: string; tag?: string };
  connectedAt: Date;
}
const clients = new Map<string, SSEClient>();

// Wire pipeline flush -> store + SSE broadcast
pipeline.on("flush", (entries: ProcessedLogEntry[]) => {
  store.append(entries);
  broadcast(entries);
});

pipeline.on("backpressure", (info: { bufferSize: number }) => {
  console.warn(`[backpressure] Buffer at ${info.bufferSize} entries`);
});

pipeline.on("error", (err: Error) => {
  console.error(`[pipeline-error] ${err.message}`);
});

/** Broadcast entries to all connected SSE clients */
function broadcast(entries: ProcessedLogEntry[]): void {
  for (const client of clients.values()) {
    for (const entry of entries) {
      if (matchesFilter(entry, client.filter)) {
        sendSSE(client.res, "log", entry);
      }
    }
  }
}

/** Check if an entry matches a client's filter */
function matchesFilter(
  entry: ProcessedLogEntry,
  filter?: SSEClient["filter"],
): boolean {
  if (!filter) return true;
  if (filter.level && entry.level !== filter.level) return false;
  if (filter.source && entry.source !== filter.source) return false;
  if (filter.tag && !entry.tags.includes(filter.tag)) return false;
  return true;
}

/** Send an SSE event to a response stream */
function sendSSE(
  res: http.ServerResponse,
  event: string,
  data: unknown,
): void {
  res.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
}

/** Parse request body as JSON */
function parseBody(req: http.IncomingMessage): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString()));
      } catch (err) {
        reject(err);
      }
    });
    req.on("error", reject);
  });
}

/** Send JSON response */
function json(
  res: http.ServerResponse,
  status: number,
  body: unknown,
): void {
  res.writeHead(status, { "Content-Type": "application/json" });
  res.end(JSON.stringify(body));
}

// Heartbeat to keep SSE connections alive
setInterval(() => {
  for (const client of clients.values()) {
    sendSSE(client.res, "heartbeat", { time: new Date().toISOString() });
  }
}, config.heartbeatIntervalMs).unref();

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url || "/", `http://${req.headers.host}`);
  const path = url.pathname;
  const method = req.method || "GET";

  // CORS headers
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader(
    "Access-Control-Allow-Methods",
    "GET, POST, OPTIONS",
  );
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");

  if (method === "OPTIONS") {
    res.writeHead(204);
    res.end();
    return;
  }

  try {
    // POST /ingest - Ingest a single log entry or batch
    if (method === "POST" && path === "/ingest") {
      const body = (await parseBody(req)) as LogEntry | LogEntry[];
      const entries = Array.isArray(body) ? body : [body];
      let accepted = 0;
      for (const entry of entries) {
        // Assign ID and timestamp if missing
        entry.id = entry.id || crypto.randomUUID();
        entry.timestamp = entry.timestamp || new Date().toISOString();
        if (pipeline.ingest(entry)) {
          accepted++;
        }
      }
      json(res, 202, {
        accepted,
        total: entries.length,
        dropped: entries.length - accepted,
      });
      return;
    }

    // GET /stream - SSE endpoint for real-time log streaming
    if (method === "GET" && path === "/stream") {
      if (clients.size >= config.maxClients) {
        json(res, 503, { error: "Too many streaming clients" });
        return;
      }

      const clientId = crypto.randomUUID();
      const filter: SSEClient["filter"] = {};
      if (url.searchParams.get("level"))
        filter.level = url.searchParams.get("level")!;
      if (url.searchParams.get("source"))
        filter.source = url.searchParams.get("source")!;
      if (url.searchParams.get("tag"))
        filter.tag = url.searchParams.get("tag")!;

      res.writeHead(200, {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        Connection: "keep-alive",
      });

      sendSSE(res, "connected", {
        clientId,
        message: "Connected to log stream",
      });

      const client: SSEClient = {
        id: clientId,
        res,
        filter: Object.keys(filter).length > 0 ? filter : undefined,
        connectedAt: new Date(),
      };
      clients.set(clientId, client);

      // Send recent history
      const history = store.query({
        limit: 50,
        ...(filter.level ? { level: filter.level as any } : {}),
        ...(filter.source ? { source: filter.source } : {}),
        ...(filter.tag ? { tag: filter.tag } : {}),
      });
      for (const entry of history) {
        sendSSE(res, "log", entry);
      }
      sendSSE(res, "history-end", {
        count: history.length,
      });

      req.on("close", () => {
        clients.delete(clientId);
        console.log(
          `[sse] Client ${clientId.slice(0, 8)} disconnected (${clients.size} active)`,
        );
      });

      console.log(
        `[sse] Client ${clientId.slice(0, 8)} connected (${clients.size} active)`,
      );
      return;
    }

    // GET /query - Query stored logs
    if (method === "GET" && path === "/query") {
      const results = store.query({
        level: (url.searchParams.get("level") as any) || undefined,
        source: url.searchParams.get("source") || undefined,
        tag: url.searchParams.get("tag") || undefined,
        since: url.searchParams.get("since") || undefined,
        limit: parseInt(url.searchParams.get("limit") || "100", 10),
        search: url.searchParams.get("search") || undefined,
      });
      json(res, 200, { count: results.length, entries: results });
      return;
    }

    // GET /stats - Pipeline and server statistics
    if (method === "GET" && path === "/stats") {
      json(res, 200, {
        pipeline: pipeline.getStats(),
        store: { size: store.size() },
        clients: {
          active: clients.size,
          max: config.maxClients,
        },
        buffer: {
          size: pipeline.getBufferSize(),
          paused: pipeline.isPaused(),
        },
      });
      return;
    }

    // GET /health - Health check
    if (method === "GET" && path === "/health") {
      json(res, 200, { status: "ok", uptime: process.uptime() });
      return;
    }

    json(res, 404, { error: "Not found" });
  } catch (err) {
    console.error(`[server-error] ${err}`);
    json(res, 500, {
      error: err instanceof Error ? err.message : "Internal error",
    });
  }
});

server.listen(config.port, config.host, () => {
  console.log(`Log streaming server running on http://${config.host}:${config.port}`);
  console.log(`  POST /ingest   - Send log entries`);
  console.log(`  GET  /stream   - SSE real-time stream`);
  console.log(`  GET  /query    - Query stored logs`);
  console.log(`  GET  /stats    - Pipeline statistics`);
  console.log(`  GET  /health   - Health check`);
});

// Graceful shutdown
function shutdown(): void {
  console.log("\nShutting down...");
  const remaining = pipeline.stop();
  if (remaining.length > 0) {
    store.append(remaining);
  }
  for (const client of clients.values()) {
    sendSSE(client.res, "shutdown", { message: "Server shutting down" });
    client.res.end();
  }
  server.close(() => {
    console.log("Server stopped.");
    process.exit(0);
  });
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
