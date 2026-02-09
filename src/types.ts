/** Severity levels for log entries */
export type LogLevel = "debug" | "info" | "warn" | "error" | "fatal";

/** A raw log entry as ingested */
export interface LogEntry {
  id: string;
  timestamp: string;
  level: LogLevel;
  source: string;
  message: string;
  metadata?: Record<string, unknown>;
}

/** A processed log entry after pipeline enrichment */
export interface ProcessedLogEntry extends LogEntry {
  processedAt: string;
  pipeline: string[];
  tags: string[];
  hash: string;
}

/** Pipeline step function signature */
export type PipelineStep = (
  entry: LogEntry | ProcessedLogEntry,
) => ProcessedLogEntry | null;

/** Configuration for the streaming server */
export interface ServerConfig {
  port: number;
  host: string;
  maxClients: number;
  heartbeatIntervalMs: number;
}

/** Configuration for the pipeline */
export interface PipelineConfig {
  steps: string[];
  bufferSize: number;
  flushIntervalMs: number;
  backpressureThreshold: number;
}

/** Stats tracked by the pipeline */
export interface PipelineStats {
  ingested: number;
  processed: number;
  dropped: number;
  errors: number;
  backpressureEvents: number;
  avgProcessingTimeMs: number;
}
