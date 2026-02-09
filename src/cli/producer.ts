import * as crypto from "node:crypto";
import type { LogEntry, LogLevel } from "../types.js";

/**
 * CLI log producer - generates synthetic log entries and sends them
 * to the streaming server via POST /ingest.
 *
 * Usage: npm run producer [-- --rate=10 --url=http://localhost:3000]
 */

const args = parseArgs(process.argv.slice(2));
const SERVER_URL = args["url"] || "http://localhost:3000";
const RATE = parseInt(args["rate"] || "5", 10); // logs per second
const BATCH_SIZE = parseInt(args["batch"] || "1", 10);
const DURATION = parseInt(args["duration"] || "0", 10); // 0 = forever

const LEVELS: LogLevel[] = ["debug", "info", "info", "info", "warn", "error", "fatal"];
const SOURCES = [
  "api-gateway",
  "auth-service",
  "user-service",
  "payment-service",
  "notification-service",
  "database-proxy",
  "cache-layer",
];

const MESSAGES: Record<LogLevel, string[]> = {
  debug: [
    "Cache miss for key user:session:abc123",
    "Evaluating rate limit for IP 10.0.3.42",
    "Database connection pool stats: active=5, idle=15",
    "Middleware chain: auth -> rateLimit -> validate -> handle",
  ],
  info: [
    "Request processed: GET /api/users/42 (200 OK, 45ms)",
    "User login successful: user_id=1042",
    "Payment processed: order_id=ORD-9821, amount=$49.99",
    "Email notification queued: template=welcome, recipient=user@example.com",
    "Health check passed: all dependencies healthy",
    "HTTP request completed: POST /api/orders (201 Created, 120ms)",
  ],
  warn: [
    "Slow query detected: SELECT * FROM orders WHERE ... (850ms)",
    "Rate limit approaching: client api-key-xyz at 80% capacity",
    "Connection pool nearing capacity: 18/20 active connections",
    "Retry attempt 2/3 for external API call to payment-gateway",
    "Request timeout approaching: 4500ms of 5000ms limit",
  ],
  error: [
    "Database connection failed: ECONNREFUSED 10.0.1.5:5432",
    "Authentication token expired for session sess_abc123",
    "Payment gateway returned HTTP 503: service unavailable",
    "Failed to send notification: SMTP connection timeout after 30s",
    "Unhandled exception in request handler: TypeError: Cannot read property 'id' of undefined",
  ],
  fatal: [
    "Out of memory: heap limit reached at 512MB",
    "Database cluster unreachable: all replicas down",
    "TLS certificate expired: unable to establish secure connections",
  ],
};

function parseArgs(argv: string[]): Record<string, string> {
  const result: Record<string, string> = {};
  for (const arg of argv) {
    const match = arg.match(/^--(\w+)=(.+)$/);
    if (match) {
      result[match[1]!] = match[2]!;
    }
  }
  return result;
}

function randomItem<T>(arr: T[]): T {
  return arr[Math.floor(Math.random() * arr.length)]!;
}

function generateLog(): LogEntry {
  const level = randomItem(LEVELS);
  return {
    id: crypto.randomUUID(),
    timestamp: new Date().toISOString(),
    level,
    source: randomItem(SOURCES),
    message: randomItem(MESSAGES[level]),
    metadata: {
      pid: process.pid,
      hostname: "producer-1",
      traceId: crypto.randomUUID().slice(0, 8),
    },
  };
}

async function sendBatch(entries: LogEntry[]): Promise<void> {
  const body = entries.length === 1 ? entries[0] : entries;
  const response = await fetch(`${SERVER_URL}/ingest`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`Ingest failed (${response.status}): ${text}`);
  }
}

async function run(): Promise<void> {
  console.log(`Log producer started`);
  console.log(`  Server: ${SERVER_URL}`);
  console.log(`  Rate: ${RATE} logs/sec`);
  console.log(`  Batch size: ${BATCH_SIZE}`);
  console.log(`  Duration: ${DURATION > 0 ? `${DURATION}s` : "unlimited"}\n`);

  const intervalMs = 1000 / (RATE / BATCH_SIZE);
  let totalSent = 0;
  let errors = 0;
  const startTime = Date.now();

  const timer = setInterval(async () => {
    // Check duration limit
    if (DURATION > 0 && Date.now() - startTime > DURATION * 1000) {
      clearInterval(timer);
      console.log(
        `\nDone. Sent ${totalSent} logs (${errors} errors) in ${DURATION}s`,
      );
      process.exit(0);
    }

    const batch = Array.from({ length: BATCH_SIZE }, generateLog);
    try {
      await sendBatch(batch);
      totalSent += batch.length;
      if (totalSent % 50 === 0) {
        process.stdout.write(
          `\r  Sent: ${totalSent} logs | Errors: ${errors} | Buffer: ${batch.length}`,
        );
      }
    } catch (err) {
      errors++;
      if (errors <= 3) {
        console.error(
          `\n  Error: ${err instanceof Error ? err.message : err}`,
        );
      }
    }
  }, intervalMs);

  process.on("SIGINT", () => {
    clearInterval(timer);
    const elapsed = ((Date.now() - startTime) / 1000).toFixed(1);
    console.log(
      `\n\nStopped. Sent ${totalSent} logs (${errors} errors) in ${elapsed}s`,
    );
    process.exit(0);
  });
}

run().catch(console.error);
