import { EventEmitter } from "node:events";
import type {
  LogEntry,
  PipelineConfig,
  PipelineStats,
  PipelineStep,
  ProcessedLogEntry,
} from "../types.js";
import { STEP_REGISTRY } from "./steps.js";

export class LogPipeline extends EventEmitter {
  private steps: PipelineStep[] = [];
  private buffer: ProcessedLogEntry[] = [];
  private config: PipelineConfig;
  private stats: PipelineStats;
  private flushTimer: ReturnType<typeof setInterval> | null = null;
  private paused = false;

  constructor(config: Partial<PipelineConfig> = {}) {
    super();
    this.config = {
      steps: config.steps || [
        "validate",
        "enrich",
        "fingerprint",
        "deduplicate",
      ],
      bufferSize: config.bufferSize || 1000,
      flushIntervalMs: config.flushIntervalMs || 100,
      backpressureThreshold: config.backpressureThreshold || 800,
    };
    this.stats = {
      ingested: 0,
      processed: 0,
      dropped: 0,
      errors: 0,
      backpressureEvents: 0,
      avgProcessingTimeMs: 0,
    };

    // Resolve step names to functions
    for (const name of this.config.steps) {
      const step = STEP_REGISTRY[name];
      if (!step) {
        throw new Error(`Unknown pipeline step: ${name}`);
      }
      this.steps.push(step);
    }

    this.startFlushing();
  }

  /** Ingest a raw log entry into the pipeline */
  ingest(entry: LogEntry): boolean {
    this.stats.ingested++;

    // Backpressure check
    if (this.buffer.length >= this.config.backpressureThreshold) {
      if (!this.paused) {
        this.paused = true;
        this.stats.backpressureEvents++;
        this.emit("backpressure", { bufferSize: this.buffer.length });
      }
    }

    // Drop if buffer is full
    if (this.buffer.length >= this.config.bufferSize) {
      this.stats.dropped++;
      this.emit("dropped", entry);
      return false;
    }

    const start = performance.now();

    try {
      let result: ProcessedLogEntry | null =
        entry as unknown as ProcessedLogEntry;
      for (const step of this.steps) {
        if (!result) break;
        result = step(result);
      }

      if (result) {
        this.buffer.push(result);
        this.stats.processed++;
        this.emit("processed", result);

        const elapsed = performance.now() - start;
        this.stats.avgProcessingTimeMs =
          (this.stats.avgProcessingTimeMs * (this.stats.processed - 1) +
            elapsed) /
          this.stats.processed;
      } else {
        this.stats.dropped++;
      }
    } catch (err) {
      this.stats.errors++;
      this.emit("error", err);
      return false;
    }

    // Resume if buffer has drained enough
    if (
      this.paused &&
      this.buffer.length < this.config.backpressureThreshold * 0.5
    ) {
      this.paused = false;
      this.emit("resumed");
    }

    return true;
  }

  /** Flush buffered entries, emitting them downstream */
  flush(): ProcessedLogEntry[] {
    const entries = this.buffer.splice(0);
    if (entries.length > 0) {
      this.emit("flush", entries);
    }
    if (
      this.paused &&
      this.buffer.length < this.config.backpressureThreshold * 0.5
    ) {
      this.paused = false;
      this.emit("resumed");
    }
    return entries;
  }

  /** Start periodic flushing */
  private startFlushing(): void {
    this.flushTimer = setInterval(() => {
      this.flush();
    }, this.config.flushIntervalMs);
    this.flushTimer.unref();
  }

  /** Stop the pipeline */
  stop(): ProcessedLogEntry[] {
    if (this.flushTimer) {
      clearInterval(this.flushTimer);
      this.flushTimer = null;
    }
    return this.flush();
  }

  /** Get current pipeline statistics */
  getStats(): PipelineStats {
    return { ...this.stats };
  }

  /** Check if pipeline is applying backpressure */
  isPaused(): boolean {
    return this.paused;
  }

  /** Get current buffer size */
  getBufferSize(): number {
    return this.buffer.length;
  }
}
