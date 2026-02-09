import { describe, it, beforeEach } from "node:test";
import assert from "node:assert/strict";
import { LogPipeline } from "../src/pipeline/pipeline.js";
import { LogStore } from "../src/store/log-store.js";
import {
  validate,
  enrich,
  fingerprint,
  createDeduplicator,
} from "../src/pipeline/steps.js";
import type { LogEntry, ProcessedLogEntry } from "../src/types.js";

function makeEntry(overrides: Partial<LogEntry> = {}): LogEntry {
  return {
    id: "test-1",
    timestamp: new Date().toISOString(),
    level: "info",
    source: "test-service",
    message: "Test log message",
    ...overrides,
  };
}

describe("Pipeline Steps", () => {
  describe("validate", () => {
    it("should pass valid entries", () => {
      const result = validate(makeEntry());
      assert.ok(result);
      assert.ok(result.pipeline.includes("validate"));
    });

    it("should drop entries missing message", () => {
      const result = validate(makeEntry({ message: "" }));
      assert.equal(result, null);
    });

    it("should drop entries missing level", () => {
      const result = validate(makeEntry({ level: "" as any }));
      assert.equal(result, null);
    });

    it("should drop entries missing source", () => {
      const result = validate(makeEntry({ source: "" }));
      assert.equal(result, null);
    });
  });

  describe("enrich", () => {
    it("should tag error-level entries with alert", () => {
      const entry = validate(makeEntry({ level: "error" }))!;
      const result = enrich(entry);
      assert.ok(result);
      assert.ok(result.tags.includes("alert"));
    });

    it("should detect timeout patterns", () => {
      const entry = validate(
        makeEntry({ message: "Request timed out after 30s" }),
      )!;
      const result = enrich(entry);
      assert.ok(result);
      assert.ok(result.tags.includes("timeout"));
    });

    it("should detect database patterns", () => {
      const entry = validate(
        makeEntry({ message: "Database query took 500ms" }),
      )!;
      const result = enrich(entry);
      assert.ok(result);
      assert.ok(result.tags.includes("database"));
    });

    it("should detect HTTP patterns", () => {
      const entry = validate(
        makeEntry({ message: "HTTP request to /api/users" }),
      )!;
      const result = enrich(entry);
      assert.ok(result);
      assert.ok(result.tags.includes("http"));
    });
  });

  describe("fingerprint", () => {
    it("should compute a hash", () => {
      const entry = validate(makeEntry())!;
      const result = fingerprint(entry);
      assert.ok(result);
      assert.ok(result.hash.length === 16);
    });

    it("should produce same hash for same content", () => {
      const e1 = validate(makeEntry())!;
      const e2 = validate(makeEntry())!;
      const r1 = fingerprint(e1);
      const r2 = fingerprint(e2);
      assert.equal(r1!.hash, r2!.hash);
    });

    it("should produce different hash for different content", () => {
      const e1 = validate(makeEntry({ message: "msg A" }))!;
      const e2 = validate(makeEntry({ message: "msg B" }))!;
      const r1 = fingerprint(e1);
      const r2 = fingerprint(e2);
      assert.notEqual(r1!.hash, r2!.hash);
    });
  });

  describe("deduplicator", () => {
    it("should pass first occurrence", () => {
      const dedup = createDeduplicator(1000);
      const entry = validate(makeEntry())!;
      entry.hash = "abc123";
      const result = dedup(entry);
      assert.ok(result);
    });

    it("should drop duplicates within window", () => {
      const dedup = createDeduplicator(1000);
      const e1 = validate(makeEntry())!;
      e1.hash = "abc123";
      const e2 = validate(makeEntry())!;
      e2.hash = "abc123";
      dedup(e1);
      const result = dedup(e2);
      assert.equal(result, null);
    });

    it("should pass different messages", () => {
      const dedup = createDeduplicator(1000);
      const e1 = validate(makeEntry())!;
      e1.hash = "hash1";
      const e2 = validate(makeEntry({ message: "different" }))!;
      e2.hash = "hash2";
      assert.ok(dedup(e1));
      assert.ok(dedup(e2));
    });
  });
});

describe("LogPipeline", () => {
  let pipeline: LogPipeline;

  beforeEach(() => {
    pipeline = new LogPipeline({
      steps: ["validate", "enrich", "fingerprint"],
      bufferSize: 100,
      flushIntervalMs: 10000, // Don't auto-flush in tests
      backpressureThreshold: 80,
    });
  });

  it("should ingest valid entries", () => {
    const result = pipeline.ingest(makeEntry());
    assert.equal(result, true);
    assert.equal(pipeline.getStats().processed, 1);
  });

  it("should track dropped entries", () => {
    pipeline.ingest(makeEntry({ message: "" }));
    assert.equal(pipeline.getStats().dropped, 1);
  });

  it("should flush buffered entries", () => {
    pipeline.ingest(makeEntry());
    pipeline.ingest(makeEntry({ message: "second" }));
    const flushed = pipeline.flush();
    assert.equal(flushed.length, 2);
    assert.equal(pipeline.getBufferSize(), 0);
  });

  it("should emit backpressure event when threshold reached", () => {
    let backpressureEmitted = false;
    pipeline.on("backpressure", () => {
      backpressureEmitted = true;
    });
    // Fill beyond threshold
    for (let i = 0; i < 85; i++) {
      pipeline.ingest(makeEntry({ message: `msg-${i}`, id: `id-${i}` }));
    }
    assert.equal(backpressureEmitted, true);
    assert.equal(pipeline.isPaused(), true);
  });

  it("should drop entries when buffer is full", () => {
    for (let i = 0; i < 105; i++) {
      pipeline.ingest(makeEntry({ message: `msg-${i}`, id: `id-${i}` }));
    }
    assert.ok(pipeline.getStats().dropped > 0);
  });

  it("should resume after flush reduces buffer", () => {
    for (let i = 0; i < 85; i++) {
      pipeline.ingest(makeEntry({ message: `msg-${i}`, id: `id-${i}` }));
    }
    assert.equal(pipeline.isPaused(), true);
    pipeline.flush();
    assert.equal(pipeline.isPaused(), false);
  });

  it("should stop cleanly", () => {
    pipeline.ingest(makeEntry());
    const remaining = pipeline.stop();
    assert.equal(remaining.length, 1);
  });
});

describe("LogStore", () => {
  let store: LogStore;

  beforeEach(() => {
    store = new LogStore(100);
  });

  function makeProcessed(
    overrides: Partial<ProcessedLogEntry> = {},
  ): ProcessedLogEntry {
    return {
      id: "test-1",
      timestamp: new Date().toISOString(),
      level: "info",
      source: "test-service",
      message: "Test message",
      processedAt: new Date().toISOString(),
      pipeline: ["validate"],
      tags: [],
      hash: "abc123",
      ...overrides,
    };
  }

  it("should append and query entries", () => {
    store.append([makeProcessed()]);
    assert.equal(store.size(), 1);
    const results = store.query();
    assert.equal(results.length, 1);
  });

  it("should filter by level", () => {
    store.append([
      makeProcessed({ level: "info" }),
      makeProcessed({ level: "error" }),
    ]);
    const results = store.query({ level: "error" });
    assert.equal(results.length, 1);
    assert.equal(results[0]!.level, "error");
  });

  it("should filter by source", () => {
    store.append([
      makeProcessed({ source: "svc-a" }),
      makeProcessed({ source: "svc-b" }),
    ]);
    const results = store.query({ source: "svc-a" });
    assert.equal(results.length, 1);
  });

  it("should filter by tag", () => {
    store.append([
      makeProcessed({ tags: ["alert"] }),
      makeProcessed({ tags: ["http"] }),
    ]);
    const results = store.query({ tag: "alert" });
    assert.equal(results.length, 1);
  });

  it("should search by text", () => {
    store.append([
      makeProcessed({ message: "Database timeout" }),
      makeProcessed({ message: "User logged in" }),
    ]);
    const results = store.query({ search: "timeout" });
    assert.equal(results.length, 1);
  });

  it("should respect limit", () => {
    const entries = Array.from({ length: 50 }, (_, i) =>
      makeProcessed({ id: `id-${i}` }),
    );
    store.append(entries);
    const results = store.query({ limit: 10 });
    assert.equal(results.length, 10);
  });

  it("should enforce ring buffer max size", () => {
    const entries = Array.from({ length: 150 }, (_, i) =>
      makeProcessed({ id: `id-${i}` }),
    );
    store.append(entries);
    assert.equal(store.size(), 100);
  });

  it("should return entries since index", () => {
    const entries = Array.from({ length: 10 }, (_, i) =>
      makeProcessed({ id: `id-${i}` }),
    );
    store.append(entries);
    const recent = store.since(7);
    assert.equal(recent.length, 3);
  });
});
