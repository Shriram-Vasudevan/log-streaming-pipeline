import type { LogLevel, ProcessedLogEntry } from "../types.js";

export interface QueryOptions {
  level?: LogLevel;
  source?: string;
  tag?: string;
  since?: string;
  limit?: number;
  search?: string;
}

/**
 * In-memory log store with ring-buffer semantics.
 * Supports querying by level, source, tag, time range, and text search.
 */
export class LogStore {
  private entries: ProcessedLogEntry[] = [];
  private maxSize: number;

  constructor(maxSize: number = 10000) {
    this.maxSize = maxSize;
  }

  /** Append entries, evicting oldest if at capacity */
  append(entries: ProcessedLogEntry[]): void {
    this.entries.push(...entries);
    // Trim to maxSize (ring buffer behavior)
    if (this.entries.length > this.maxSize) {
      this.entries = this.entries.slice(this.entries.length - this.maxSize);
    }
  }

  /** Query logs with optional filters */
  query(opts: QueryOptions = {}): ProcessedLogEntry[] {
    let results = this.entries;

    if (opts.level) {
      results = results.filter((e) => e.level === opts.level);
    }
    if (opts.source) {
      results = results.filter((e) => e.source === opts.source);
    }
    if (opts.tag) {
      results = results.filter((e) => e.tags.includes(opts.tag!));
    }
    if (opts.since) {
      const since = new Date(opts.since).getTime();
      results = results.filter(
        (e) => new Date(e.timestamp).getTime() >= since,
      );
    }
    if (opts.search) {
      const pattern = new RegExp(opts.search, "i");
      results = results.filter((e) => pattern.test(e.message));
    }
    if (opts.limit) {
      results = results.slice(-opts.limit);
    }

    return results;
  }

  /** Get total stored count */
  size(): number {
    return this.entries.length;
  }

  /** Get entries since a given index (for streaming catchup) */
  since(index: number): ProcessedLogEntry[] {
    return this.entries.slice(index);
  }

  /** Clear all entries */
  clear(): void {
    this.entries = [];
  }
}
