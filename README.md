# Log Streaming Pipeline

A multi-step log streaming system built with Node.js and TypeScript. Features a configurable processing pipeline with real-time SSE streaming, backpressure management, and CLI tools.

## Architecture

```
Producer → POST /ingest → [Pipeline] → Store → SSE /stream → Consumer
                            │
                    validate → enrich → fingerprint → deduplicate
```

### Pipeline Steps

1. **Validate** – Drop entries missing required fields
2. **Enrich** – Auto-tag based on level and message patterns (timeout, database, http, error)
3. **Fingerprint** – SHA-256 content hash for deduplication
4. **Deduplicate** – Suppress repeated messages within a time window

### Backpressure

The pipeline uses a bounded buffer with configurable thresholds. When the buffer fills past 80%, backpressure events are emitted and new entries are dropped at capacity.

## Quick Start

```bash
npm install

# Terminal 1: Start the server
npm run server

# Terminal 2: Start producing logs
npm run producer

# Terminal 3: Watch the stream
npm run consumer
```

## API Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/ingest` | POST | Ingest single or batch log entries |
| `/stream` | GET | SSE real-time log stream |
| `/query` | GET | Query stored logs with filters |
| `/stats` | GET | Pipeline and server statistics |
| `/health` | GET | Health check |

### Query Parameters

**`/stream`** and **`/query`** support: `level`, `source`, `tag`, `since`, `limit`, `search`

### Producer Options

```bash
npm run producer -- --rate=20 --batch=5 --duration=60 --url=http://localhost:3000
```

### Consumer Options

```bash
npm run consumer -- --level=error --source=api-gateway --format=json
```

Formats: `pretty` (default), `json`, `compact`

## Testing

```bash
npm test
```

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | 3000 | Server port |
| `HOST` | 0.0.0.0 | Server host |
| `MAX_CLIENTS` | 100 | Max SSE connections |
| `HEARTBEAT_MS` | 15000 | SSE heartbeat interval |
