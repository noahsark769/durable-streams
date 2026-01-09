# Durable Streams Architecture Analysis

This document provides an in-depth analysis of the Durable Streams backend architecture to help evaluate whether this pattern is suitable for your use case (agent chat loop with trigger.dev).

## Table of Contents

1. [Overview](#overview)
2. [Backend Structure & Framework](#backend-structure--framework)
3. [Deployment](#deployment)
4. [Persistence](#persistence)
5. [Streaming Mechanisms](#streaming-mechanisms)
6. [Error Handling](#error-handling)
7. [Network Retries & Reconnection](#network-retries--reconnection)
8. [Scaling Considerations](#scaling-considerations)
9. [Suitability Assessment](#suitability-assessment)

---

## Overview

Durable Streams is an **append-only log protocol over HTTP** with exactly-once semantics. Think of it as "Kafka-lite" but:
- No broker installation required
- Works through standard HTTP infrastructure (CDNs, load balancers)
- Designed for real-time streaming to browsers/clients
- Provides exactly-once delivery via idempotent producers

**Core abstraction:** A stream is an immutable, append-only byte sequence identified by a URL. Once data is written at a position, it never changes.

---

## Backend Structure & Framework

### Production Server: Caddy Plugin (Go)

The production server is implemented as a **Caddy v2 plugin** written in Go:

```
packages/caddy-plugin/
├── handler.go          # HTTP request routing (24KB)
├── module.go           # Caddy module registration
├── cmd/                # CLI entry point
└── store/              # Storage layer
    ├── store.go        # Store interface
    ├── memory_store.go # In-memory implementation
    ├── file_store.go   # Persistent file-backed store
    ├── bbolt.go        # BoltDB for metadata
    ├── segment.go      # Append-only segment files
    └── offset.go       # Offset type handling
```

**Why Caddy?**
- Production-grade HTTP server with automatic HTTPS
- Plugin architecture allows custom handlers
- Built-in middleware for logging, metrics, rate limiting
- Handles HTTP/2, connection pooling, graceful shutdown

### Development Server: TypeScript

For development/testing, there's also a TypeScript server:

```
packages/server/
├── src/server.ts       # Express-like HTTP handling (40KB)
├── src/store.ts        # In-memory store
└── src/file-store.ts   # LMDB-backed persistent store
```

### HTTP API (5 Operations)

| Method | Endpoint | Purpose |
|--------|----------|---------|
| `PUT` | `/stream/{id}` | Create stream (idempotent) |
| `HEAD` | `/stream/{id}` | Get stream metadata |
| `GET` | `/stream/{id}?offset=X` | Read from offset |
| `POST` | `/stream/{id}` | Append data |
| `DELETE` | `/stream/{id}` | Delete stream |

### Live Modes

The `GET` endpoint supports three modes:

1. **Catch-up** (default): Return all data from offset immediately
2. **Long-poll** (`?live=long-poll`): Wait up to 30s for new data
3. **SSE** (`?live=sse`): Server-Sent Events streaming

---

## Deployment

### Configuration (Caddyfile)

```caddyfile
:4437 {
  route /v1/stream/* {
    durable_streams {
      data_dir ./data                    # Persistence directory
      max_file_handles 200               # LRU cache size
      long_poll_timeout 30s              # Max wait for long-poll
      sse_reconnect_interval 60s         # Force SSE reconnect
    }
  }
}
```

### Deployment Options

1. **Standalone Binary**
   ```bash
   durable-streams-server run --config Caddyfile
   ```

2. **Docker** (build your own from cmd/)

3. **Embedded in Caddy** (as plugin)

### Directory Structure (File Store)

```
./data/
├── metadata/
│   └── metadata.db              # BoltDB (stream config, producer state)
└── streams/
    └── {encoded-path}~{ts}~{rand}/
        └── data.seg             # Append-only message log
```

The directory naming scheme (`path~timestamp~random`) allows:
- Safe concurrent deletion
- Immediate stream recreation after delete
- No name collisions

---

## Persistence

### Two-Tier Architecture

**Tier 1: Metadata (BoltDB)**
- Stream configuration (content-type, TTL, expiry)
- Current offset
- Producer state (epoch, last sequence per producer)
- ACID transactions for metadata updates

**Tier 2: Data (Segment Files)**
- Append-only log files
- Length-prefixed message format: `[4-byte length][data]`
- Max message size: 64MB
- No compaction currently (streams grow unbounded)

### Message Format

```
+----------+----------+----------+----------+
| len (4B) | data...  | len (4B) | data...  |
+----------+----------+----------+----------+
```

For JSON mode, each value is stored separately with comma delimiters for efficient array reconstruction.

### Durability Guarantees

**Current limitation:** Non-atomic between data append and metadata update:

```
1. Append data to segment file  ✓
2. Update producer state in BoltDB
   ← CRASH WINDOW HERE
```

If crash occurs between steps, duplicate data may be accepted on retry. Mitigation: clients can bump epoch after crash.

### File Handle Pooling

LRU cache of open file handles (default 100) to avoid repeated open/close:

```go
type FilePool struct {
    cache    *lru.Cache[string, *SegmentWriter]
    maxSize  int
}
```

---

## Streaming Mechanisms

### Long-Polling

**Server-side flow:**
```
1. Client: GET /stream?offset=X&live=long-poll
2. Server: Check if data exists at offset
3. If yes: Return immediately with 200 OK
4. If no: Add client to wait queue
5. On new append: Notify all waiters
6. On timeout (30s): Return 204 No Content
```

**Go implementation:**
```go
type longPollManager struct {
    mu      sync.Mutex
    waiters map[string][]chan struct{}  // path → channels
}
```

**TypeScript implementation:**
```typescript
pendingLongPolls: Array<{
    path: string
    offset: string
    resolve: (msgs) => void
    timeoutId: NodeJS.Timeout
}>
```

### Server-Sent Events (SSE)

Only available for `text/*` or `application/json` content types.

**Event format:**
```
event: data
data: [
data: {"msg":"one"},
data: {"msg":"two"},
data: ]

event: control
data: {"streamNextOffset":"...","streamCursor":"...","upToDate":true}
```

**Key features:**
- Line terminator sanitization (prevents injection attacks)
- Periodic control events with cursor for CDN collapsing
- Forced reconnection every ~60s (for CDN compatibility)
- 100ms internal polling interval

### Cursor System (CDN Collapsing)

Prevents infinite cache loops when multiple CDN nodes are caching:

```go
// Time-based interval (20 seconds default)
currentCursor = (now - epoch) / intervalSeconds

// Monotonic progression with jitter
if clientCursor >= currentCursor {
    return clientCursor + randomJitter
}
return currentCursor
```

---

## Error Handling

### HTTP Status Codes

| Code | Meaning | When |
|------|---------|------|
| 200 | Success | Idempotent create, producer write |
| 201 | Created | New stream created |
| 204 | No Content | Non-producer append, duplicate, long-poll timeout |
| 304 | Not Modified | ETag cache hit |
| 400 | Bad Request | Invalid JSON, empty body, malformed request |
| 403 | Forbidden | Stale producer epoch (zombie fencing) |
| 404 | Not Found | Stream doesn't exist |
| 409 | Conflict | Config mismatch, sequence gap |
| 410 | Gone | Offset pruned by retention |
| 429 | Rate Limited | Too many requests |
| 5xx | Server Error | Internal errors (retryable) |

### Idempotent Producer Errors

**Zombie fencing (403):**
```
← 403 Forbidden
← Producer-Epoch: 5  (server's current epoch)

Client was at epoch 3, server has seen epoch 5 from same producer-id
```

**Sequence gap (409):**
```
← 409 Conflict
← Producer-Expected-Seq: 7
← Producer-Received-Seq: 10

Client jumped from seq 6 to 10, skipping 7-9
```

**Duplicate (204):**
```
← 204 No Content

Already received this (epoch, seq) - safe to ignore
```

---

## Network Retries & Reconnection

### Client Retry Strategy (TypeScript)

**File:** `packages/client/src/fetch.ts`

```typescript
// Exponential backoff with full jitter
const delay = initialDelay * Math.pow(multiplier, attempt)
const jitter = Math.random() * delay
const waitMs = Math.min(jitter, maxDelay)

// Defaults:
initialDelay: 100ms
maxDelay: 60s
multiplier: 1.3x
```

**Retryable conditions:**
- Network errors (connection refused, timeout)
- 429 (rate limited) - honors Retry-After header
- 5xx (server errors)

**Non-retryable:**
- 4xx (except 429) - client errors

### SSE Reconnection

The TypeScript client has sophisticated SSE handling:

```typescript
// Detect proxy buffering issues (connections closing immediately)
if (connectionDuration < minDuration) {
    consecutiveShortConnections++

    if (consecutiveShortConnections >= 3) {
        // Automatic fallback to long-polling
        sseFallbackToLongPoll = true
    }
}
```

### Page Visibility (Browser)

```typescript
document.addEventListener('visibilitychange', () => {
    if (document.hidden) {
        // PAUSE: Abort current request
        state = 'pause-requested'
        abortController.abort()
    } else {
        // RESUME: Skip live mode on first request
        justResumedFromPause = true
    }
})
```

This prevents wasted requests when tab is hidden.

### Go Client Retry

```go
type RetryPolicy struct {
    MaxRetries   int           // 3
    InitialDelay time.Duration // 100ms
    MaxDelay     time.Duration // 30s
    Multiplier   float64       // 2.0
}
```

---

## Scaling Considerations

### Memory

**In-memory store:**
- All stream data lives in memory
- No size limits - will OOM if streams grow too large
- Suitable for: dev/test, small datasets, ephemeral streams

**File store:**
- Metadata cache in memory (~100-200 bytes per stream)
- File handle pool (default 100 handles)
- Data read from disk on demand
- Memory usage: `O(stream_count * metadata_size + file_pool_size * handle_overhead)`

**Estimation:**
- 10,000 streams × 200 bytes = ~2MB metadata
- 100 file handles × ~4KB buffer each = ~400KB
- Plus BoltDB mmap overhead (~10-100MB depending on metadata size)

### CPU

**Hot paths:**
- Offset parsing (string manipulation)
- JSON mode array flattening
- Long-poll notification dispatch
- SSE line terminator splitting

**Not CPU-bound for most workloads.** The bottleneck is usually I/O (disk, network).

### Parallelism

**Concurrency model:**
- Go: Goroutines per request
- TypeScript: Node.js event loop + async/await

**Locking granularity:**
- Stream-level RWMutex for metadata access
- Per-producer mutex for sequence validation
- Global mutex for long-poll notification

**Potential bottleneck:** Single stream with many concurrent writers will serialize on producer lock.

### Horizontal Scaling

**Current architecture:** Single-node only

**To scale horizontally, you would need:**
1. Shared storage backend (S3, distributed filesystem)
2. Distributed metadata store (Redis, etcd, CockroachDB)
3. Distributed long-poll notification (Redis pub/sub, NATS)
4. Sticky sessions or consistent hashing for SSE

**The protocol supports this** (stateless HTTP, cursor-based pagination) but the current implementation is single-node.

### Throughput Estimates

Based on the architecture:
- **Writes:** ~10K-50K appends/sec (file store, varies by message size)
- **Reads:** ~50K-100K reads/sec (cached metadata, hot paths)
- **Long-poll:** ~10K concurrent waiters (limited by goroutines/memory)
- **SSE:** ~1K-5K concurrent connections (limited by file handles/memory)

These are rough estimates - benchmark for your workload.

---

## Suitability Assessment

### Good Fit For

1. **Real-time streaming to browsers**
   - SSE support with automatic fallback
   - Page visibility handling
   - CDN-friendly cursor system

2. **Agent/LLM streaming**
   - Append-only is natural for token streams
   - Resume from offset after disconnect
   - JSON mode for structured events

3. **Exactly-once producer semantics**
   - Idempotent producers with epoch/sequence
   - Safe retries without duplicates
   - Zombie fencing for distributed producers

4. **Simple deployment**
   - Single binary, no external dependencies
   - File-based persistence
   - Works behind CDNs/proxies

### Potential Concerns

1. **Single-node limitation**
   - No built-in horizontal scaling
   - Need custom work for HA/failover

2. **No compaction**
   - Streams grow unbounded
   - Must use TTL/expiry or external cleanup

3. **Non-atomic writes**
   - Crash between data/metadata can cause duplicates
   - Mitigated by epoch bumping

4. **Limited query capability**
   - Offset-based only, no filtering
   - Can't query "messages where X"

### Comparison to trigger.dev

| Aspect | trigger.dev | Durable Streams |
|--------|-------------|-----------------|
| Abstraction | Jobs & runs | Streams & messages |
| Persistence | Database-backed | File-based |
| Scaling | Managed/distributed | Single-node |
| Real-time | Polling/webhooks | SSE/long-poll native |
| Exactly-once | Via job idempotency | Idempotent producers |
| Resume | From job state | From stream offset |

### Recommendation

**Durable Streams is well-suited for:**
- Streaming LLM tokens/events to frontend
- Persisting agent conversation history
- Resume-able long-running operations

**Consider keeping trigger.dev for:**
- Job orchestration and scheduling
- Retry logic for external API calls
- Background task management

**Hybrid approach:** Use trigger.dev for orchestration, Durable Streams for real-time client updates.

---

## Key Files Reference

| File | Purpose |
|------|---------|
| `PROTOCOL.md` | Complete protocol specification (43KB) |
| `packages/caddy-plugin/handler.go` | HTTP request routing |
| `packages/caddy-plugin/store/file_store.go` | Persistent storage |
| `packages/client/src/fetch.ts` | Retry/backoff logic |
| `packages/client/src/idempotent-producer.ts` | Exactly-once writes |
| `packages/client/src/response.ts` | SSE/long-poll handling |
