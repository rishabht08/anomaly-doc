# Log Pattern Mining & Anomaly Detection — System Documentation

This document describes the end-to-end architecture for log ingestion, template mining, pattern aggregation, and real-time anomaly detection. It covers the upstream pipeline (capture service, log template miner) and the **capture-anomaly** service (this repository), with detailed explanations of every statistical calculation used to detect anomalies.

---

## Table of Contents

1. [System Overview](#1-system-overview)
2. [End-to-End Data Flow](#2-end-to-end-data-flow)
3. [Upstream: Capture Service & Kafka Consumers](#3-upstream-capture-service--kafka-consumers)
4. [Upstream: Log Template Miner](#4-upstream-log-template-miner)
5. [Upstream: Pattern Aggregation & Quickwit Export](#5-upstream-pattern-aggregation--quickwit-export)
6. [capture-anomaly Service](#6-capture-anomaly-service)
7. [Streaming Statistics (Welford + EWMA)](#7-streaming-statistics-welford--ewma)
8. [Anomaly Detection — All Calculations](#8-anomaly-detection--all-calculations)
9. [Data Models & Schemas](#9-data-models--schemas)
10. [Persistence & Caching](#10-persistence--caching)
11. [Configuration Reference](#11-configuration-reference)
12. [Deployment](#12-deployment)

---

## 1. System Overview

The platform turns raw application logs into mined log templates, tracks how often each template appears over time, and flags unusual changes in that traffic. The pipeline has four major stages:

| Stage | Component | Role |
|-------|-----------|------|
| 1 | **Capture service** | Ingests logs from agents and publishes them to Kafka |
| 2 | **Quickwit log consumer** | One consumer group that indexes raw logs into Quickwit for search |
| 3 | **Log template miner** | Another consumer group that mines log templates, aggregates counts, and publishes pattern snapshots |
| 4 | **capture-anomaly** (this repo) | Consumes pattern snapshots, maintains streaming stats, detects anomalies, persists results |

```mermaid
flowchart LR
    subgraph ingest["Log Ingestion"]
        Agents["Application Agents"]
        Capture["Capture Service"]
    end

    subgraph kafka["Kafka"]
        LogTopic["log topic"]
        PatternMinerTopic["pattern-miner topic"]
        AnomalyTopic["log-anomaly-detection topic"]
    end

    subgraph consumers["Consumer Groups"]
        QWConsumer["Quickwit Consumer"]
        Miner["Log Template Miner"]
        AnomalySvc["capture-anomaly"]
    end

    subgraph storage["Storage"]
        Quickwit["Quickwit\n(raw logs + patterns)"]
        Redis["Redis\n(hot stats cache)"]
        CH["ClickHouse\n(stats + anomalies)"]
        PG["Postgres\n(tenant onboarding)"]
    end

    Agents --> Capture
    Capture --> LogTopic
    LogTopic --> QWConsumer --> Quickwit
    LogTopic --> PatternMinerTopic
    PatternMinerTopic --> Miner
    Miner --> Quickwit
    Miner --> AnomalyTopic
    AnomalyTopic --> AnomalySvc
    AnomalySvc --> Redis
    AnomalySvc --> CH
    AnomalySvc --> PG
```

---

## 2. End-to-End Data Flow

At a high level, a single log line travels through the system like this:

```mermaid
sequenceDiagram
    participant App as Application
    participant Cap as Capture Service
    participant Kafka as Kafka
    participant Miner as Log Template Miner
    participant QW as Quickwit
    participant Anomaly as capture-anomaly
    participant CH as ClickHouse

    App->>Cap: Emit log line
    Cap->>Kafka: Publish to log topic

    par Quickwit indexing
        Kafka->>QW: Quickwit consumer stores raw log
    and Template mining
        Kafka->>Miner: pattern-miner consumer group
        Miner->>Miner: Mine template via Drain tree
        Miner->>Miner: Aggregate by (tenantId, patternId)
        Note over Miner: Every FLUSH_INTERVAL_SECONDS
        Miner->>QW: Store mined patterns
        Miner->>Kafka: Publish PatternAggregate to log-anomaly-detection
    end

    Kafka->>Anomaly: capture-anomaly consumer group
    Anomaly->>Anomaly: Load stats, run detectors, update Welford
    Anomaly->>CH: Flush anomalies + pattern stats
```

**Key idea:** The miner produces periodic **snapshots** — not individual log lines — telling capture-anomaly "pattern X had count Y in the last 30-second window." capture-anomaly compares each snapshot against the historical distribution for that pattern and flags anything unusual.

---

## 3. Upstream: Capture Service & Kafka Consumers

The capture service receives logs from Middleware agents (or compatible sources) and publishes them to Kafka. Multiple **consumer groups** read the same log stream independently — each group maintains its own offset and processes messages at its own pace.

```mermaid
flowchart TB
    Capture["Capture Service"]
    KafkaTopic["Kafka Log Topic"]

    Capture --> KafkaTopic

    KafkaTopic --> CG1["Consumer Group: Quickwit Indexer"]
    KafkaTopic --> CG2["Consumer Group: log-template-miner"]

    CG1 --> Quickwit["Quickwit\n(raw log storage & search)"]
    CG2 --> Miner["Log Template Miner\n(this doc §4)"]
```

| Consumer Group | Purpose |
|----------------|---------|
| **Quickwit indexer** | Stores raw logs in Quickwit for full-text search and querying |
| **log-template-miner** | Mines log templates, aggregates pattern counts, publishes to `log-anomaly-detection` |

Because consumer groups are independent, Quickwit indexing and template mining do not block each other.

---

## 4. Upstream: Log Template Miner

The **Log Template Miner** (`log-patterns-miner`) is deployed as a Kubernetes StatefulSet (see `deploy/miner-deploy.yaml`). It runs the `log-template-miner` Kafka consumer group on the `pattern-miner` topic.

### 4.1 Architecture

```mermaid
flowchart TB
    subgraph kafka_in["Kafka Input"]
        Topic["pattern-miner topic\n(128 partitions)"]
    end

    subgraph miner["Log Template Miner (StatefulSet, N replicas)"]
        Consumer["Kafka Consumer\n(group: log-template-miner)"]
        
        subgraph workers["Mining Workers (parallel)"]
            W1["Worker 1\nqueue max: QUEUE_MAX_SIZE"]
            W2["Worker 2"]
            WN["Worker N\n(NUM_MINING_WORKERS)"]
        end

        Tree["Drain Mining Tree\n(persisted to filesystem)"]
        AggQueue["Aggregation Queue\nkey: (tenantId, patternId)\nmax: MAX_AGGREGATE_KEYS"]
    end

    subgraph kafka_out["Kafka Output"]
        AnomalyTopic["log-anomaly-detection"]
    end

    subgraph external["External"]
        QW["Quickwit"]
        FS["Filesystem\n(mining tree state)"]
    end

    Topic --> Consumer
    Consumer --> W1 & W2 & WN
    W1 & W2 & WN --> Tree
    Tree --> FS
    W1 & W2 & WN --> AggQueue
    AggQueue -->|"every FLUSH_INTERVAL_SECONDS"| AnomalyTopic
    AggQueue -->|"async Quickwit consumer"| QW
```

### 4.2 Mining Workers

The miner runs **N parallel mining workers** (configured via `NUM_MINING_WORKERS`, default 8 in production). Each worker:

1. **Pulls logs** from the shared Kafka consumer dispatch.
2. **Maintains a bounded mining queue** (`QUEUE_MAX_SIZE`, default 10,000) — backpressure prevents unbounded memory growth.
3. **Processes each log** by inserting it into a **Drain mining tree** (Drain3-style template mining algorithm).
4. **Persists the mining tree** to the local filesystem so state survives restarts.

The mining tree learns templates over time. For example, raw logs like:

```
error connecting to redis://10.0.0.1:6379
error connecting to redis://10.0.0.2:6379
```

collapse into a single template:

```
error connecting to <*>
```

Each unique template is assigned a **patternId** within a tenant.

### 4.3 Aggregation by Key

After mining, the worker generates a composite key:

```
key = (tenantId, patternId)
```

All logs matching the same template for the same tenant are aggregated under this key. The aggregation queue tracks, per key:

| Field | Description |
|-------|-------------|
| `tenantId` | Tenant identifier |
| `patternId` | Unique pattern ID within the tenant |
| `template` | The mined log template string |
| `count` | Number of log lines in the current window |
| `firstSeen` | Timestamp of the first log in the window |
| `lastSeen` | Timestamp of the last log in the window |
| `severityText` | Log severity (e.g. ERROR, WARN) |
| `serviceName` | Originating service name |
| `meta_data` | Additional metadata from the log |

The aggregation queue has a maximum size (`MAX_AGGREGATE_KEYS`, default 50,000) to bound memory.

### 4.4 Flush Cycle

Every **FLUSH_INTERVAL_SECONDS** (default 30s):

1. **All aggregated keys are flushed** from the aggregation queue.
2. **Patterns are produced to Quickwit** via an async Quickwit consumer for durable storage and search.
3. **Pattern snapshots are published to Kafka** on the `log-anomaly-detection` topic (when `ANOMALY_KAFKA_ENABLED=1`).

Each flushed message is a JSON **PatternAggregate** — a rolling count snapshot for one `(tenantId, patternId)` pair over the aggregation window (`WINDOW_SECONDS`, default 30s).

### 4.5 Miner Configuration (Production)

From `deploy/miner-deploy.yaml`:

| Variable | Value | Meaning |
|----------|-------|---------|
| `KAFKA_TOPIC` | `pattern-miner` | Input topic |
| `KAFKA_GROUP_ID` | `log-template-miner` | Consumer group |
| `KAFKA_ANOMALY_TOPIC` | `log-anomaly-detection` | Output topic for anomaly pipeline |
| `NUM_MINING_WORKERS` | `8` | Parallel mining workers |
| `FLUSH_INTERVAL_SECONDS` | `30` | Aggregation flush interval |
| `WINDOW_SECONDS` | `30` | Aggregation window size |
| `MAX_MINING_LENGTH` | `512` | Max log line length for mining |
| `QUEUE_MAX_SIZE` | `10000` | Per-worker queue capacity |
| `MAX_AGGREGATE_KEYS` | `50000` | Max keys in aggregation queue |
| `TOTAL_REPLICAS` | `4` | StatefulSet replica count |
| `TOTAL_PARTITIONS` | `128` | Kafka partition count |
| `QUICKWIT_URL` | `http://quickwit:7280` | Quickwit endpoint |

---

## 5. Upstream: Pattern Aggregation & Quickwit Export

After each flush interval, two downstream actions happen in parallel:

```mermaid
flowchart LR
    Agg["Aggregation Queue\n(tenantId, patternId) keys"]
    
    Agg -->|"async"| QWConsumer["Quickwit Consumer"]
    Agg -->|"Kafka produce"| AnomalyTopic["log-anomaly-detection"]

    QWConsumer --> QW["Quickwit Store\n(patterns indexed for search)"]
    AnomalyTopic --> AnomalySvc["capture-anomaly\n(this service)"]
```

| Destination | What is stored | Purpose |
|-------------|------------------|---------|
| **Quickwit** | Mined patterns with counts and metadata | Search, dashboards, historical pattern lookup |
| **log-anomaly-detection topic** | PatternAggregate JSON snapshots | Real-time anomaly detection by capture-anomaly |

The Kafka message published to `log-anomaly-detection` looks like:

```json
{
  "tenantId": "acme-corp",
  "patternId": 42,
  "template": "error connecting to %s",
  "count": 10,
  "lastSeen": 1717000000000000000,
  "firstSeen": 1716999900000000000,
  "severityText": "ERROR",
  "serviceName": "api-gateway"
}
```

This is the **sole input** to the capture-anomaly service.

---

## 6. capture-anomaly Service

**capture-anomaly** is the service in this repository. It consumes `PatternAggregate` messages from the `log-anomaly-detection` Kafka topic, maintains streaming statistics per `(tenantId, patternId)`, runs six anomaly detectors, and persists both stats and detected anomalies.

### 6.1 Internal Architecture

```mermaid
flowchart TB
    subgraph kafka_layer["Kafka Layer"]
        Topic["log-anomaly-detection"]
        Consumer["Kafka Consumer\n(franz-go, worker pool)"]
    end

    subgraph processing["Processing Layer"]
        Processor["Processor\nload → detect → update → persist"]
        Detectors["6 Anomaly Detectors"]
        Welford["Welford + EWMA\nstat updater"]
    end

    subgraph cache_layer["Three-Tier Cache"]
        L1["L1: In-Memory LRU\n10k entries, 5 min TTL"]
        L2["L2: Redis\nasync writes, 7 day TTL"]
        L3["L3: ClickHouse\ndirty flush, 120s interval"]
    end

    subgraph output["Output"]
        AnomalyBuf["Anomaly Buffer\n(per-tenant, in-memory)"]
        CHAnomalies["ClickHouse\nv2_log_anomalies"]
        CHStats["ClickHouse\npattern_stats"]
    end

    subgraph gate["Tenant Gate"]
        PG["Postgres\nfirst_anomaly_check"]
        RedisFS["Redis\nfirst_anomaly_check:{tenantId}"]
    end

    Topic --> Consumer --> Processor
    Processor --> Detectors
    Processor --> Welford
    Processor --> L1 --> L2 --> L3
    L3 --> CHStats
    Detectors --> AnomalyBuf --> CHAnomalies
    Processor --> gate
    PG --> gate
    RedisFS --> gate
```

### 6.2 Component Map

| Package | File | Role |
|---------|------|------|
| `cmd/capture-anomaly/` | `main.go` | Entrypoint — wires all components |
| `internal/kafka/` | `consumer.go` | Franz-go consumer with worker pool |
| `internal/processor/` | `processor.go` | Core pipeline orchestration |
| `internal/stats/` | `welford.go`, `anomaly.go`, `constants.go` | All statistical calculations |
| `internal/model/` | `pattern_aggregate.go`, `pattern_stats.go`, `log_anomaly.go` | Domain types |
| `internal/cache/` | `pattern_stats.go`, `tenant_first_seen.go`, `flusher.go` | Three-tier cache + tenant gate |
| `internal/anomaly/` | `buffer.go` | In-memory anomaly buffer + CH flush |
| `internal/clickhouse/` | `pattern_stats.go`, `log_anomalies.go` | Per-tenant DDL and batch inserts |
| `internal/postgres/` | `first_seen.go` | Tenant onboarding timestamp |
| `internal/httpserver/` | `server.go` | `GET /health` on port 5200 |

### 6.3 Event Processing Pipeline

For every Kafka message, the processor executes this exact sequence:

```mermaid
flowchart TD
    A["Kafka message arrives\n(PatternAggregate JSON)"] --> B["Parse JSON"]
    B --> C["loadState(tenantId, patternId)\nL1 LRU → L2 Redis → L3 ClickHouse"]
    C --> D{"IsAnomalyDetectionEnabled\n(tenantId)?"}
    
    D --> E{"Prior state\nexists?"}
    
    E -->|"No (brand-new pattern)"| F{"Anomaly detection\nenabled?"}
    F -->|"Yes"| G["Record NEW_PATTERN anomaly"]
    F -->|"No"| H["InitPatternStats silently"]
    G --> H
    H --> I["Persist stats → return"]
    
    E -->|"Yes (existing pattern)"| J{"Anomaly detection\nenabled?"}
    J -->|"Yes"| K["runAnomalyChecks\n(5 detectors, pre-update state)"]
    J -->|"No"| L["Skip detection"]
    K --> M["UpdateStreamingStats\n(Welford + EWMA + last_seen_ts)"]
    L --> M
    M --> N["Persist updated stats"]
    
    K --> O["Record anomalies → buffer → ClickHouse flush"]
```

**Critical ordering:** Anomaly checks always run against **pre-update** statistics. The Welford/EWMA update happens **after** detection. This ensures the current count `x` is compared against the historical baseline, not a baseline that already includes `x`.

Multiple anomaly types can fire on a single event — they are independent checks, not mutually exclusive.

### 6.4 Tenant Onboarding Gate

Before any anomaly is recorded, the service checks whether the tenant has been active long enough. This prevents false positives during the initial data collection period.

```mermaid
flowchart LR
    Event["PatternAggregate arrives"] --> Check{"time.Since(firstSeen)\n>= ANOMALY_CHECK_DELAY_HOURS?"}
    Check -->|"No"| Silent["Process stats silently\n(no anomalies recorded)"]
    Check -->|"Yes"| Detect["Run all anomaly detectors"]
```

**firstSeen lookup order:**

1. In-memory LRU cache
2. Redis key `first_anomaly_check:{tenantId}` → `{"first_seen": <unix_ms>}`
3. Postgres `account_setting` table (key: `first_anomaly_check`)
4. If missing everywhere → record `time.Now()` in Postgres + Redis + LRU

Production default: **24 hours** (`ANOMALY_CHECK_DELAY_HOURS=24`).

### 6.5 Kafka Consumer Design

The consumer uses a **worker pool** pattern to decouple Kafka polling from processing latency:

```
Poll loop (1 goroutine)
    │
    ├── fetch records from Kafka
    │
    └── dispatch to worker channel (buffered: workers × 4)
            │
            ├── Worker 1 ──► handleRecord → processor
            ├── Worker 2 ──► handleRecord → processor
            ├── ...
            └── Worker N ──► handleRecord → processor
```

This prevents slow Redis/ClickHouse writes from stalling Kafka fetch, which would cause consumer group rebalances.

| Setting | Default | Production |
|---------|---------|------------|
| `KAFKA_TOPIC` | `log-anomaly-detection` | `log-anomaly-detection` |
| `KAFKA_CONSUMER_GROUP` | `capture-anomaly` | `capture-anomaly` |
| `KAFKA_WORKERS` | `8` | `8` |

---

## 7. Streaming Statistics (Welford + EWMA)

Each `(tenantId, patternId)` pair maintains **O(1) streaming state** — no raw sample history is stored. This allows the service to track millions of patterns without unbounded memory growth.

### 7.1 State Fields

| Field | JSON key | Description |
|-------|----------|-------------|
| `SamplesSeen` | `n` | Number of aggregation windows processed |
| `Mean` | `mu` | Running arithmetic mean of `count` values |
| `M2` | `m2` | Welford sum of squared deviations |
| `EWMA` | `e` | Exponentially weighted moving average of `count` |
| `LastSeenTS` | `t` | `lastSeen` from the most recently processed event |

Redis key format: `pattern_stats:{tenantId}:{patternId}`

### 7.2 First Observation — InitPatternStats

When a pattern is seen for the first time (no state in LRU, Redis, or ClickHouse):

```
n       = 1
μ       = x          (x = event.count)
M₂      = 0
EWMA    = x
last_seen_ts = event.lastSeen
```

Where `x` is the count from the first PatternAggregate snapshot.

Implementation: `internal/stats/welford.go` → `InitPatternStats`

### 7.3 Welford Online Update

For every subsequent observation with count `x`, Welford's online algorithm updates mean and variance in O(1):

```
n       ← n + 1
δ       ← x - μ_old
μ       ← μ_old + δ/n
δ₂      ← x - μ_new
M₂      ← M₂ + δ × δ₂
EWMA    ← α × x + (1 - α) × EWMA_old       where α = 0.2
last_seen_ts ← event.lastSeen
```

**Why Welford?** Computing variance naively requires storing all past samples or recomputing from scratch. Welford's algorithm maintains running mean and sum-of-squared-deviations incrementally, giving numerically stable variance estimates in constant time and space.

**Sample variance** (used for standard deviation):

```
σ² = M₂ / (n - 1)        (Bessel's correction)
```

Implementation: `internal/stats/welford.go` → `UpdateWelford`, `UpdateStreamingStats`

### 7.4 EWMA (Exponentially Weighted Moving Average)

The EWMA gives more weight to recent observations, making it sensitive to recent shifts in traffic:

```
EWMA_new = α × x + (1 - α) × EWMA_old
```

With `α = 0.2` (configured as `EWMAAlpha`):

- 20% weight on the current count
- 80% weight on the historical EWMA

This means the EWMA reacts to sustained changes within roughly 5–10 windows, while the Welford mean reflects the full history. Comparing EWMA to mean is the basis for **behavior drift** detection.

### 7.5 Worked Example

Suppose a pattern has been observed 200 times with mean μ = 10 and M₂ = 100 × 199 (giving σ = 10). A new snapshot arrives with count x = 50:

**Z-score calculation:**

```
σ = sqrt(M₂ / (n - 1)) = sqrt(19900 / 199) = sqrt(100) = 10
z = (x - μ) / σ = (50 - 10) / 10 = 4.0
```

Since z = 4.0 > 3.0 (threshold), this triggers a **COUNT_SPIKE** anomaly.

After detection, Welford update:

```
n = 201
δ = 50 - 10 = 40
μ = 10 + 40/201 = 10.199
δ₂ = 50 - 10.199 = 39.801
M₂ = 19900 + 40 × 39.801 = 21492.04
EWMA = 0.2 × 50 + 0.8 × (previous EWMA)
```

This example is validated in `internal/stats/anomaly_test.go`.

---

## 8. Anomaly Detection — All Calculations

The service implements **six anomaly detectors**. Five run on existing patterns (requiring prior state); one runs on brand-new patterns. All constants are defined in `internal/stats/constants.go`:

| Constant | Value | Purpose |
|----------|-------|---------|
| `WarmupSamples` | **20** | Minimum observations before statistical detectors fire |
| `ZThreshold` | **3.0** | Z-score cutoff for spike/drop |
| `EWMAAlpha` | **0.2** | EWMA smoothing factor |
| `ZeroTrafficMeanThreshold` | **20.0** | Minimum historical mean for zero-traffic |
| `DriftStddevMultiplier` | **2.0** | EWMA–mean separation threshold |
| `InactivityThreshold` | **60 minutes** | Gap between observations for inactivity |

Detectors run in this order (all independent — multiple can fire on one event):

```mermaid
flowchart TD
    Event["PatternAggregate\n(count = x)"] --> D1["1. PATTERN_INACTIVE"]
    D1 --> D2["2. ZERO_TRAFFIC"]
    D2 --> D3["3. BEHAVIOR_DRIFT"]
    D3 --> D4["4. COUNT_SPIKE"]
    D4 --> D5["5. COUNT_DROP"]
    
    Event --> D6["6. NEW_PATTERN\n(only if no prior state)"]
```

---

### 8.1 Standard Deviation (Foundation)

Used by z-score, spike, drop, and drift detectors.

**Formula:**

```
if n < 2 or M₂/(n-1) ≤ 0:
    σ is undefined → detector skipped

σ = sqrt(M₂ / (n - 1))
```

**Implementation:** `ComputeStddev(s PatternStats) → (stddev, ok)`

**When undefined:** If fewer than 2 samples exist, or all counts were identical (zero variance), standard deviation cannot be estimated and z-score-based detectors are skipped for that event.

---

### 8.2 Z-Score (Foundation)

The z-score measures how many standard deviations the current count deviates from the historical mean:

```
z = (x - μ) / σ
```

Where:
- `x` = current event count
- `μ` = Welford running mean (pre-update)
- `σ` = sample standard deviation (pre-update)

**Interpretation:**

| z value | Meaning |
|---------|---------|
| z = 0 | Current count equals the mean |
| z = 1 | One standard deviation above mean |
| z = 3 | Three standard deviations above (very unusual) |
| z = -3 | Three standard deviations below (very unusual drop) |

**Implementation:** `ZScore(s PatternStats, x float64) → (z, ok)`

---

### 8.3 Detector 1: `PATTERN_INACTIVE`

**What it detects:** A pattern that was historically active has stopped appearing for an extended period, then suddenly reappears.

**Business meaning:** A service was logging this error pattern regularly, went silent for over an hour, and is now logging again. This could indicate a service restart, deployment, or intermittent failure.

**Formula:**

```
Requires: n ≥ 20 (WarmupSamples)
Requires: last_seen_ts > 0 AND event.lastSeen > last_seen_ts

gap = event.lastSeen - last_seen_ts    (as time.Duration)

Anomaly if: gap > 60 minutes
```

**Extra stat recorded:** `inactivity_seconds = gap.Seconds()`

**Example:**

```
State:  n=100, last_seen_ts = T₀ (1:00 PM)
Event:  lastSeen = T₀ + 90 minutes (2:30 PM)

gap = 90 minutes > 60 minutes → PATTERN_INACTIVE ✓
inactivity_seconds = 5400
```

**Note:** This compares consecutive window **end timestamps**, not the duration of the aggregation window itself. If the miner flushes every 30 seconds but a pattern doesn't appear for 60+ minutes, the gap between the stored `last_seen_ts` and the new event's `lastSeen` will exceed the threshold.

**Implementation:** `DetectInactivity(s PatternStats, eventTS int64)`

---

### 8.4 Detector 2: `ZERO_TRAFFIC`

**What it detects:** A pattern that normally receives significant traffic suddenly reports zero count in the current window.

**Business meaning:** An error pattern that typically fires dozens of times per window has gone completely silent. This could mean the underlying issue was fixed, or the service stopped emitting logs entirely.

**Formula:**

```
Requires: n ≥ 20 (WarmupSamples)

Anomaly if: x == 0 AND μ > 20.0
```

Where:
- `x` = current count (must be exactly 0)
- `μ` = historical mean (must exceed 20.0)

**Why μ > 20?** This threshold prevents false positives on low-traffic patterns that naturally fluctuate to zero. Only patterns with a historically high mean (more than 20 logs per window on average) trigger this detector.

**Example:**

```
State:  n=100, μ=25, EWMA=24
Event:  count = 0

0 == 0 ✓  AND  25 > 20 ✓  → ZERO_TRAFFIC ✓
```

**Counter-example (no anomaly):**

```
State:  n=100, μ=10
Event:  count = 0

0 == 0 ✓  BUT  10 > 20 ✗  → no anomaly (low-traffic pattern)
```

**Implementation:** `DetectZeroTraffic(s PatternStats, count float64)`

---

### 8.5 Detector 3: `BEHAVIOR_DRIFT`

**What it detects:** A sustained shift in traffic level — the recent EWMA has diverged significantly from the long-run mean.

**Business meaning:** Unlike a one-time spike (caught by z-score), behavior drift indicates a **gradual, sustained change**. For example, an error pattern that used to appear ~10 times per window is now consistently appearing ~40 times — the EWMA catches this trend while the mean still reflects the old baseline.

**Formula:**

```
Requires: n ≥ 20 (WarmupSamples)
Requires: σ computable (n ≥ 2, variance > 0)

Anomaly if: |EWMA - μ| > 2.0 × σ
```

**Extra stat recorded:** `stddev` (when computable)

**Example:**

```
State:  n=200, μ=10, EWMA=40, M₂=100×199 → σ=10

|EWMA - μ| = |40 - 10| = 30
2.0 × σ = 2.0 × 10 = 20

30 > 20  → BEHAVIOR_DRIFT ✓
```

**Counter-example (no anomaly):**

```
State:  n=200, μ=10, EWMA=12, σ=10

|12 - 10| = 2
2.0 × 10 = 20

2 > 20 ✗  → no drift (EWMA still near mean)
```

**Why EWMA vs mean?** The Welford mean reflects the entire history equally. The EWMA (α=0.2) weights recent observations more heavily. When traffic gradually shifts, EWMA moves toward the new level while the mean lags behind. The divergence between them signals a sustained behavioral change rather than a one-off spike.

**Implementation:** `DetectBehaviorDrift(s PatternStats)`

---

### 8.6 Detector 4: `COUNT_SPIKE`

**What it detects:** The current count is unusually **high** compared to historical variance — a sudden burst of log activity for this pattern.

**Business meaning:** An error pattern that normally appears ~10 times per window suddenly appears 50 times. This could indicate a cascading failure, retry storm, or new deployment issue.

**Formula:**

```
Requires: n ≥ 20 (WarmupSamples)
Requires: σ computable

z = (x - μ) / σ

Anomaly if: z > 3.0
```

**Extra stat recorded:** `zscore`

**Example (from test suite):**

```
State:  n=200, μ=10, M₂=100×199 → σ=10
Event:  count = 50

z = (50 - 10) / 10 = 4.0
4.0 > 3.0  → COUNT_SPIKE ✓
```

**Statistical interpretation:** A z-score of 3.0 corresponds to approximately the 99.87th percentile of a normal distribution. Counts above this threshold are statistically rare under the established baseline.

**Implementation:** `DetectSpikeAnomaly(s PatternStats, x float64)`

---

### 8.7 Detector 5: `COUNT_DROP`

**What it detects:** The current count is unusually **low** compared to historical variance — a sudden reduction in log activity for this pattern.

**Business meaning:** An error pattern that normally appears ~50 times per window suddenly appears only 10 times. This could indicate partial recovery, traffic routing change, or sampling issues.

**Formula:**

```
Requires: n ≥ 20 (WarmupSamples)
Requires: σ computable

z = (x - μ) / σ

Anomaly if: z < -3.0
```

**Extra stat recorded:** `zscore`

**Example (from test suite):**

```
State:  n=200, μ=50, M₂=100×199 → σ=10
Event:  count = 10

z = (10 - 50) / 10 = -4.0
-4.0 < -3.0  → COUNT_DROP ✓
```

**Implementation:** `DetectDropAnomaly(s PatternStats, x float64)`

---

### 8.8 Detector 6: `NEW_PATTERN`

**What it detects:** A log template that has never been seen before for this tenant.

**Business meaning:** A new type of log message has appeared — potentially a new error, a new service version, or a configuration change producing unfamiliar log formats.

**Formula:**

```
Requires: no prior state (LRU + Redis + ClickHouse all miss)
Requires: IsAnomalyDetectionEnabled == true (tenant delay elapsed)

Action:
  1. Record NEW_PATTERN anomaly
  2. InitPatternStats(count, lastSeen)
  3. Persist and return (no Welford update, no other detectors)
```

**No z-score is computed** — the anomaly is flagged purely because the pattern is genuinely new.

**Before tenant delay:** New patterns still initialize stats (building the baseline) but no anomaly is recorded. This allows the system to accumulate history during the onboarding period.

**Implementation:** `internal/processor/processor.go` → new-pattern branch in `ProcessPatternAggregate`

---

### 8.9 Anomaly Output

When any detector fires, the service:

1. **Logs** a structured JSON message at INFO level with fields: `ANOMALY_TYPE`, `tenant`, `pattern`, `template`, `count`, `severityText`
2. **Appends** a `LogAnomalyRow` to the in-memory anomaly buffer (keyed by tenant)
3. **Flushes** to ClickHouse on the next tick (`ANOMALY_FLUSH_INTERVAL_SEC`, default 120s)

Each anomaly row stored in ClickHouse (`db_{tenantId}.v2_log_anomalies`):

| Column | Source |
|--------|--------|
| `pattern_id` | event.patternId |
| `template` | event.template |
| `anomaly_type` | detector label (e.g. `COUNT_SPIKE`) |
| `observed_count` | event.count |
| `window_start_ts` | Unix epoch ms of event.firstSeen |
| `window_end_ts` | Unix epoch ms of event.lastSeen |
| `stats` | Map: `samples_seen`, `mean`, `m2`, `ewma` + extras (`zscore`, `stddev`, `inactivity_seconds`) |
| `severityText` | from event |
| `serviceName` | from event |

---

### 8.10 Detector Summary Table

| # | Type | Requires | Condition | Extra Stats |
|---|------|----------|-----------|-------------|
| 1 | `PATTERN_INACTIVE` | n ≥ 20 | gap(last_seen_ts → event.lastSeen) > 60 min | `inactivity_seconds` |
| 2 | `ZERO_TRAFFIC` | n ≥ 20 | count == 0 AND mean > 20 | — |
| 3 | `BEHAVIOR_DRIFT` | n ≥ 20, σ defined | \|EWMA - mean\| > 2σ | `stddev` |
| 4 | `COUNT_SPIKE` | n ≥ 20, σ defined | z > 3.0 | `zscore` |
| 5 | `COUNT_DROP` | n ≥ 20, σ defined | z < -3.0 | `zscore` |
| 6 | `NEW_PATTERN` | no prior state, tenant delay elapsed | first sighting | — |

---

## 9. Data Models & Schemas

### 9.1 PatternAggregate (Kafka Input)

Published by the log template miner to `log-anomaly-detection`:

```json
{
  "tenantId": "acme-corp",
  "patternId": 42,
  "template": "error connecting to %s",
  "count": 10,
  "lastSeen": 1717000000000000000,
  "firstSeen": 1716999900000000000,
  "severityText": "ERROR",
  "serviceName": "api-gateway"
}
```

| Field | Type | Description |
|-------|------|-------------|
| `tenantId` | string | Tenant identifier |
| `patternId` | int | Unique pattern ID within tenant |
| `template` | string | Drain3-style mined log template |
| `count` | int | Log count in the aggregation window |
| `lastSeen` | int64 | Window end timestamp (typically nanoseconds) |
| `firstSeen` | int64 | Window start timestamp |
| `severityText` | string | Log severity label |
| `serviceName` | string | Originating service |

Timestamps are auto-detected by magnitude (seconds, milliseconds, microseconds, or nanoseconds) via `internal/model/timestamp.go`.

### 9.2 PatternStats (Streaming State)

Maintained per `(tenantId, patternId)` in Redis and ClickHouse:

```json
{
  "n": 200,
  "mu": 10.0,
  "m2": 19900.0,
  "e": 12.5,
  "t": 1717000000000000000
}
```

### 9.3 ClickHouse Tables (Per Tenant)

Each tenant gets database `db_{tenantId}`.

**`pattern_stats`** — latest streaming stats per pattern:

```sql
CREATE TABLE pattern_stats (
    pattern_id Int32,
    samples_seen Int64,
    mean Float64,
    m2 Float64,
    ewma Float64,
    last_seen Int64,
    updated_at DateTime64(3) DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY pattern_id
```

**`v2_log_anomalies`** — detected anomaly events:

```sql
CREATE TABLE v2_log_anomalies (
    pattern_id Int32,
    template String,
    anomaly_type LowCardinality(String),
    observed_count UInt64,
    window_start_ts UInt64,
    window_end_ts UInt64,
    stats Map(String, Float64),
    severityText String,
    serviceName String
) ENGINE = MergeTree
PARTITION BY toDate(fromUnixTimestamp64Milli(toInt64(window_end_ts)))
ORDER BY (window_end_ts, anomaly_type, pattern_id)
```

---

## 10. Persistence & Caching

### 10.1 Three-Tier Cache Architecture

```mermaid
flowchart TB
    Processor["Processor\n(read/write)"]
    
    subgraph tiers["Cache Tiers"]
        L1["L1: In-Memory LRU\n10,000 entries, 5 min TTL\n(synchronous read/write)"]
        L2["L2: Redis\n7 day key TTL\n(async write queue, 10k jobs)"]
        L3["L3: ClickHouse\n(durable, dirty flush every 120s)"]
    end

    Processor -->|"1. read"| L1
    L1 -->|"miss"| L2
    L2 -->|"miss"| L3
    L3 -->|"hit: backfill L1 + L2"| L1
    
    Processor -->|"write"| L1
    L1 --> L2
    L1 -->|"mark dirty"| L3
```

| Tier | Capacity / TTL | Read | Write |
|------|----------------|------|-------|
| L1 in-memory LRU | 10,000 entries, 5 min TTL | First lookup (sync) | Sync on every update |
| L2 Redis | 7 day key TTL | On L1 miss | Async via background write queue |
| L3 ClickHouse | Durable | On Redis miss; backfills upper tiers | Periodic dirty flush (120s) |

**Read path:** L1 → L2 → L3. On ClickHouse hit, stats are backfilled into Redis and L1.

**Write path:** Every update writes to L1 synchronously, enqueues async Redis write, and marks the row dirty for ClickHouse flush.

### 10.2 Redis Keys

| Key Pattern | TTL | Content |
|-------------|-----|---------|
| `pattern_stats:{tenantId}:{patternId}` | 7 days | JSON blob of PatternStats |
| `first_anomaly_check:{tenantId}` | none | `{"first_seen": <unix_ms>}` |

### 10.3 Dirty Tracker & ClickHouse Flush

Pattern stats are not written to ClickHouse on every event (too expensive). Instead:

1. Each `Set()` call marks the `(tenantId, patternId)` row as **dirty** with the latest stats snapshot.
2. A background goroutine flushes dirty rows every `CLICKHOUSE_FLUSH_INTERVAL_SEC` (120s).
3. After successful insert, the dirty tracker **acks** the flush using compare-and-swap — if the stats changed during the flush, the row stays dirty for the next tick.

Anomaly rows use a separate in-memory buffer with its own flush interval (`ANOMALY_FLUSH_INTERVAL_SEC`, 120s). Failed flushes are requeued.

### 10.4 Shutdown Behavior

On `SIGINT` or `SIGTERM`:

1. Kafka consumer and HTTP server stop accepting new work
2. Remaining anomaly rows are flushed to ClickHouse
3. Dirty pattern stats are flushed to ClickHouse
4. Pending async Redis writes are drained
5. Redis, ClickHouse, and Postgres connections close

---

## 11. Configuration Reference

### 11.1 capture-anomaly Environment Variables

#### Kafka

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BROKERS` | `localhost:9092` | Comma-separated broker addresses |
| `KAFKA_TOPIC` | `log-anomaly-detection` | Topic to consume |
| `KAFKA_CONSUMER_GROUP` | `capture-anomaly` | Consumer group ID |
| `KAFKA_CLIENT_ID` | hostname | Client identifier |
| `KAFKA_WORKERS` | `8` | Parallel message processors |

#### Redis

| Variable | Default | Description |
|----------|---------|-------------|
| `REDIS_ADDR` | `localhost:7379` | Redis host:port |
| `REDIS_PASSWORD` | — | Authentication password |
| `REDIS_DB` | `0` | Database index |

#### ClickHouse

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_ADDR` | `localhost:8123` | ClickHouse address |
| `CLICKHOUSE_USER` | `default` | Username |
| `CLICKHOUSE_PASSWORD` | — | Password |
| `CLICKHOUSE_DATABASE` | `default` | Connection database |
| `CLICKHOUSE_FLUSH_INTERVAL_SEC` | `120` | Pattern stats flush interval |
| `ANOMALY_FLUSH_INTERVAL_SEC` | `120` | Anomaly rows flush interval |

#### Detection

| Variable | Default | Description |
|----------|---------|-------------|
| `ANOMALY_CHECK_DELAY_HOURS` | `12` | Hours after tenant first_seen before detection (prod: 24) |
| `POSTGRES_DSN` | *(required)* | Postgres for tenant onboarding timestamps |
| `HTTP_PORT` | `5200` | Health check server port |

#### Detection Constants (code-level, not env-configurable)

Defined in `internal/stats/constants.go`:

| Constant | Value |
|----------|-------|
| `WarmupSamples` | 20 |
| `ZThreshold` | 3.0 |
| `EWMAAlpha` | 0.2 |
| `ZeroTrafficMeanThreshold` | 20.0 |
| `DriftStddevMultiplier` | 2.0 |
| `InactivityThreshold` | 60 minutes |

---

## 12. Deployment

### 12.1 capture-anomaly

Deployed as a Kubernetes Deployment (`deploy/anomaly-deploy.yaml`):

| Setting | Value |
|---------|-------|
| Replicas | 1 |
| Namespace | `mw-backend` |
| Image | `ghcr.io/middleware-labs/log-capture-anomaly` |
| Port | 5200 (HTTP health) |
| Resources | 250m–1 CPU, 512Mi memory |

### 12.2 log-patterns-miner

Deployed as a Kubernetes StatefulSet (`deploy/miner-deploy.yaml`):

| Setting | Value |
|---------|-------|
| Replicas | 1 (configurable to 4) |
| Namespace | `mw-backend` |
| Image | `ghcr.io/middleware-labs/log-patterns-miner` |
| Port | 5123 (HTTP health) |
| Resources | 500m–2 CPU, 1–4Gi memory |

### 12.3 Full Production Topology

```mermaid
flowchart TB
    subgraph k8s["Kubernetes (mw-backend namespace)"]
        subgraph miner_pods["log-patterns-miner (StatefulSet)"]
            M1["Pod 0\nREPLICA_ID=0"]
            M2["Pod 1\nREPLICA_ID=1"]
            M3["Pod ..."]
            M4["Pod 3\nREPLICA_ID=3"]
        end

        AnomalyPod["capture-anomaly\n(Deployment, 1 replica)"]
    end

    subgraph infra["Infrastructure"]
        Kafka["Kafka\n128 partitions\nns1005571:9092"]
        Quickwit["Quickwit\n:7280"]
        Redis["Redis\nredis-front-master:6379"]
        CH["ClickHouse\n147.135.65.77:8123"]
        PG["Postgres\npgdb.mw-frontend:5432"]
    end

    Kafka -->|"pattern-miner topic"| miner_pods
    miner_pods --> Quickwit
    miner_pods -->|"log-anomaly-detection topic"| AnomalyPod
    AnomalyPod --> Redis
    AnomalyPod --> CH
    AnomalyPod --> PG
```

---

## Appendix: Quick Reference — Detection Decision Tree

```mermaid
flowchart TD
    Start["PatternAggregate received\ncount = x"] --> Load["Load stats for\n(tenantId, patternId)"]
    Load --> TenantGate{"Tenant onboarded?\n(≥ delay hours)"}
    
    TenantGate -->|"No"| UpdateOnly["Update stats silently"]
    TenantGate -->|"Yes"| NewCheck{"First time\nseeing pattern?"}
    
    NewCheck -->|"Yes"| NewPattern["NEW_PATTERN ✓\nInit stats, return"]
    NewCheck -->|"No"| Warmup{"n ≥ 20?"}
    
    Warmup -->|"No"| UpdateStats["Update Welford + EWMA"]
    Warmup -->|"Yes"| Inactive{"gap > 60 min?"}
    
    Inactive -->|"Yes"| A1["PATTERN_INACTIVE ✓"]
    Inactive -->|"No"| Zero{"x == 0 AND μ > 20?"}
    
    Zero -->|"Yes"| A2["ZERO_TRAFFIC ✓"]
    Zero -->|"No"| Drift{"|EWMA - μ| > 2σ?"}
    
    Drift -->|"Yes"| A3["BEHAVIOR_DRIFT ✓"]
    Drift -->|"No"| Spike{"z > 3.0?"}
    
    Spike -->|"Yes"| A4["COUNT_SPIKE ✓"]
    Spike -->|"No"| Drop{"z < -3.0?"}
    
    Drop -->|"Yes"| A5["COUNT_DROP ✓"]
    Drop -->|"No"| UpdateStats
    
    A1 & A2 & A3 & A4 & A5 --> UpdateStats
    UpdateStats --> Persist["Persist stats\n(LRU + Redis + mark dirty)"]
    NewPattern --> Persist
    UpdateOnly --> Persist
```
