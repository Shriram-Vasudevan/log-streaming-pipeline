import * as crypto from "node:crypto";
import type { LogEntry, ProcessedLogEntry } from "../types.js";

/** Step 1: Parse and validate the log entry */
export function validate(
  entry: LogEntry | ProcessedLogEntry,
): ProcessedLogEntry | null {
  if (!entry.message || !entry.level || !entry.source) {
    return null; // Drop invalid entries
  }
  const processed = entry as ProcessedLogEntry;
  processed.processedAt = processed.processedAt || new Date().toISOString();
  processed.pipeline = processed.pipeline || [];
  processed.tags = processed.tags || [];
  processed.hash = processed.hash || "";
  processed.pipeline.push("validate");
  return processed;
}

/** Step 2: Enrich with computed fields */
export function enrich(
  entry: LogEntry | ProcessedLogEntry,
): ProcessedLogEntry | null {
  const processed = entry as ProcessedLogEntry;

  // Auto-tag based on level
  if (entry.level === "error" || entry.level === "fatal") {
    processed.tags.push("alert");
  }

  // Auto-tag based on message patterns
  if (/timeout|timed?\s*out/i.test(entry.message)) {
    processed.tags.push("timeout");
  }
  if (/exception|error|fail/i.test(entry.message)) {
    processed.tags.push("error-pattern");
  }
  if (/database|db|sql|query/i.test(entry.message)) {
    processed.tags.push("database");
  }
  if (/http|request|response|api/i.test(entry.message)) {
    processed.tags.push("http");
  }

  processed.pipeline.push("enrich");
  return processed;
}

/** Step 3: Compute content hash for deduplication */
export function fingerprint(
  entry: LogEntry | ProcessedLogEntry,
): ProcessedLogEntry | null {
  const processed = entry as ProcessedLogEntry;
  const content = `${entry.source}:${entry.level}:${entry.message}`;
  processed.hash = crypto.createHash("sha256").update(content).digest("hex").slice(0, 16);
  processed.pipeline.push("fingerprint");
  return processed;
}

/** Step 4: Filter out debug-level in production mode */
export function filterDebug(
  entry: LogEntry | ProcessedLogEntry,
): ProcessedLogEntry | null {
  if (entry.level === "debug") {
    return null; // Drop debug entries
  }
  const processed = entry as ProcessedLogEntry;
  processed.pipeline.push("filterDebug");
  return processed;
}

/** Step 5: Rate-limit duplicate messages (stateful) */
export function createDeduplicator(windowMs: number = 5000) {
  const seen = new Map<string, number>();

  // Periodic cleanup
  setInterval(() => {
    const now = Date.now();
    for (const [key, ts] of seen) {
      if (now - ts > windowMs) {
        seen.delete(key);
      }
    }
  }, windowMs).unref();

  return function deduplicate(
    entry: LogEntry | ProcessedLogEntry,
  ): ProcessedLogEntry | null {
    const processed = entry as ProcessedLogEntry;
    const key = processed.hash || `${entry.source}:${entry.message}`;
    const lastSeen = seen.get(key);
    const now = Date.now();

    if (lastSeen && now - lastSeen < windowMs) {
      return null; // Deduplicated
    }

    seen.set(key, now);
    processed.pipeline.push("deduplicate");
    return processed;
  };
}

/** Registry of all available steps */
export const STEP_REGISTRY: Record<
  string,
  (entry: LogEntry | ProcessedLogEntry) => ProcessedLogEntry | null
> = {
  validate,
  enrich,
  fingerprint,
  filterDebug,
  deduplicate: createDeduplicator(),
};
