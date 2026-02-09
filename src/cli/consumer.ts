/**
 * CLI log consumer - connects to the SSE stream and displays
 * real-time log entries with color-coded formatting.
 *
 * Usage: npm run consumer [-- --url=http://localhost:3000 --level=error --source=api-gateway]
 */

const args = parseArgs(process.argv.slice(2));
const SERVER_URL = args["url"] || "http://localhost:3000";
const LEVEL_FILTER = args["level"] || "";
const SOURCE_FILTER = args["source"] || "";
const TAG_FILTER = args["tag"] || "";
const FORMAT = args["format"] || "pretty"; // pretty | json | compact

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

// ANSI color codes
const COLORS: Record<string, string> = {
  reset: "\x1b[0m",
  dim: "\x1b[2m",
  red: "\x1b[31m",
  green: "\x1b[32m",
  yellow: "\x1b[33m",
  blue: "\x1b[34m",
  magenta: "\x1b[35m",
  cyan: "\x1b[36m",
  white: "\x1b[37m",
  bgRed: "\x1b[41m",
  bgYellow: "\x1b[43m",
};

const LEVEL_COLORS: Record<string, string> = {
  debug: COLORS["dim"]!,
  info: COLORS["green"]!,
  warn: COLORS["yellow"]!,
  error: COLORS["red"]!,
  fatal: COLORS["bgRed"]! + COLORS["white"]!,
};

interface LogEvent {
  id: string;
  timestamp: string;
  level: string;
  source: string;
  message: string;
  tags: string[];
  pipeline: string[];
  hash: string;
}

function formatLog(entry: LogEvent): string {
  if (FORMAT === "json") {
    return JSON.stringify(entry);
  }

  const time = new Date(entry.timestamp).toLocaleTimeString();
  const levelColor = LEVEL_COLORS[entry.level] || "";
  const level = `${levelColor}${entry.level.toUpperCase().padEnd(5)}${COLORS["reset"]}`;
  const source = `${COLORS["cyan"]}${entry.source.padEnd(22)}${COLORS["reset"]}`;
  const tags =
    entry.tags.length > 0
      ? ` ${COLORS["dim"]}[${entry.tags.join(",")}]${COLORS["reset"]}`
      : "";

  if (FORMAT === "compact") {
    return `${time} ${level} ${entry.message}`;
  }

  // pretty (default)
  return `${COLORS["dim"]}${time}${COLORS["reset"]} ${level} ${source} ${entry.message}${tags}`;
}

async function connect(): Promise<void> {
  const params = new URLSearchParams();
  if (LEVEL_FILTER) params.set("level", LEVEL_FILTER);
  if (SOURCE_FILTER) params.set("source", SOURCE_FILTER);
  if (TAG_FILTER) params.set("tag", TAG_FILTER);

  const url = `${SERVER_URL}/stream?${params}`;
  console.log(`Connecting to ${url}...\n`);

  let retryCount = 0;
  const maxRetries = 10;
  const baseDelay = 1000;

  async function connectStream(): Promise<void> {
    try {
      const response = await fetch(url, {
        headers: { Accept: "text/event-stream" },
      });

      if (!response.ok) {
        throw new Error(`HTTP ${response.status}: ${response.statusText}`);
      }

      if (!response.body) {
        throw new Error("No response body");
      }

      retryCount = 0; // Reset on successful connection
      console.log("Connected! Streaming logs...\n");

      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";
      let eventType = "";

      while (true) {
        const { done, value } = await reader.read();
        if (done) break;

        buffer += decoder.decode(value, { stream: true });
        const lines = buffer.split("\n");
        buffer = lines.pop() || "";

        for (const line of lines) {
          if (line.startsWith("event: ")) {
            eventType = line.slice(7);
          } else if (line.startsWith("data: ")) {
            const data = line.slice(6);
            try {
              const parsed = JSON.parse(data);
              handleEvent(eventType, parsed);
            } catch {
              // Skip unparseable data
            }
          }
        }
      }

      // Connection closed, try reconnecting
      console.log("\nConnection closed. Reconnecting...");
      await reconnect();
    } catch (err) {
      console.error(
        `Connection error: ${err instanceof Error ? err.message : err}`,
      );
      await reconnect();
    }
  }

  async function reconnect(): Promise<void> {
    retryCount++;
    if (retryCount > maxRetries) {
      console.error("Max retries exceeded. Exiting.");
      process.exit(1);
    }
    const delay = Math.min(baseDelay * Math.pow(2, retryCount - 1), 30000);
    console.log(`Retry ${retryCount}/${maxRetries} in ${delay}ms...`);
    await new Promise((r) => setTimeout(r, delay));
    await connectStream();
  }

  function handleEvent(event: string, data: unknown): void {
    switch (event) {
      case "log":
        console.log(formatLog(data as LogEvent));
        break;
      case "connected":
        // Already logged connection status
        break;
      case "history-end": {
        const d = data as { count: number };
        if (d.count > 0) {
          console.log(
            `${COLORS["dim"]}--- ${d.count} historical entries above ---${COLORS["reset"]}\n`,
          );
        }
        break;
      }
      case "heartbeat":
        // Silent
        break;
      case "shutdown":
        console.log("\nServer shutting down.");
        process.exit(0);
        break;
      default:
        break;
    }
  }

  await connectStream();
}

connect().catch((err) => {
  console.error(`Fatal: ${err}`);
  process.exit(1);
});
