# System Architecture Overview

**EvoHelix** is a distributed AgentOps platform designed around one core invariant: **improving an AI agent continuously must never degrade online serving stability, cause external side effects during evaluation, or lose state across crashes**.

To enforce that invariant, EvoHelix splits workloads into six loosely coupled subsystems backed by purpose-fit storage engines.

---

## 1. End-to-End Topology

```mermaid
flowchart TB
    subgraph Online["Online Serving & Capture Plane"]
        Clients["Online Clients"] --> GW["Gateway Replicas<br/>SSE Pass-Through + Session-Sticky Router<br/>Dual Vyukov Rings + 256 MiB Budget + WAL"]
        GW -->|"prod.traces (LZ4, acks=1)"| Kafka[("Kafka")]
        GW -->|">64 KiB payloads"| MinIO[("MinIO")]
        GW -.->|"1s fast buckets"| Canary["Canary Controller"]
        GW -.->|"Watch /evohelix/config/route"| Etcd[("etcd")]
    end

    subgraph Storage["OLAP & Evolution Plane"]
        Kafka --> Ingester["Trace Ingester"] --> CK[("ClickHouse<br/>traces MergeTree")]
        CK -->|"Badcase Mining + PII Mask"| Canary
    end

    subgraph Eval["Distributed Evaluation & Sandbox Plane"]
        Canary -->|"Paired Baseline & Candidate Jobs"| PG[("PostgreSQL<br/>State Machine & Outbox")]
        Sched["Scheduler (etcd Leader)"] <-->|"Expand / Lease Reclaim / Outbox"| PG
        Sched -->|"llm.req.eval.<model>"| Kafka
        Worker["Eval Workers (KEDA 0..8)"] <-->|"SKIP LOCKED / Fencing CAS"| PG
        Worker -->|"L1 / L2 / L3 Replay"| Proxy["Replay Proxy<br/>Redis + MinIO + PG Advisory Lock"]
        Worker -->|"WebSocket/SPDY Exec"| Sandbox["K8s Warm Pod Pool<br/>evohelix-sandboxes"]
    end

    subgraph Inference["Async Pull Inference Plane"]
        Kafka -->|"llm.req.online + llm.req.eval.*"| Consumer["Model Consumer<br/>Per-Model Pools + 9:1 Fair Slots"]
        Consumer <-->|"Lua Dual RPM/TPM"| Redis[("Redis")]
        Consumer --> Upstream["LLM Providers / Mock LLM"]
        Consumer -->|"llm.reply.events [0,1]=online [2,3]=eval"| Kafka
        Kafka -.->|"eval replies"| Worker
        Kafka -.->|"online replies -> Redis Pub/Sub"| GW
    end

    subgraph Observability["Observability & Control"]
        GW -.-> Prom[("Prometheus (1s scrape)")]
        Proxy -.-> Prom
        Consumer -.-> Prom
        Sched -.-> Prom
        Canary -.->|"30s slow window"| Prom
        Canary -->|"Generation CAS"| Etcd
        Prom --> Grafana["Grafana (15 Panels)"]
    end
```

---

## 2. Storage & State Boundaries

Each storage system owns a single class of state—no dual-write ambiguity across OLTP, OLAP, and blob tiers:

| Store | Role | Key Data Structures |
| :--- | :--- | :--- |
| **PostgreSQL** (`deploy/sql/postgres.sql`) | Strongly consistent OLTP state machine | `eval_jobs`, `eval_tasks` (step state, `attempt_id`, `lease_expire_at`, Transactional Outbox columns), `eval_results`, `config_releases`, `release_history`, `gateway_seconds`, `gateway_current_route`, plus transaction advisory locks for `replay-proxy` |
| **etcd** | Linearizable coordination & low-latency config distribution | `/evohelix/config/versions/<ver>` (immutable configs), `/evohelix/config/route` (canary routing pointer guarded by `generation` CAS), `/evohelix/scheduler/leader`, `/evohelix/canary/leader`, `/workers/<id>` (6s worker liveness leases) |
| **Kafka** | Durable asynchronous streaming & physical model isolation | `prod.traces`, `llm.req.online`, `llm.req.eval.<model>` (4 partitions each), `llm.reply.events` (partitions `0,1` online / `2,3` eval) |
| **ClickHouse** (`deploy/sql/clickhouse.sql`) | Append-only OLAP trace analytics | `traces` (`MergeTree ORDER BY (toDate(occurred_at), trace_id, event_id)`) feeding periodic badcase mining |
| **MinIO** | Immutable object & blob storage (`If-None-Match: *`) | `bodies/<event_id>/<field>` (>64 KiB offloads), `datasets/<ver>.json`, `recordings/<b64(set)>/draft|index|live-cache`, `recording-indexes/`, `recording-objects/`, `evolution/leads/latest.json` |
| **Redis** | Sub-millisecond coordination & hot caching | `inference:quota:<provider>:<model>` (Lua continuous RPM/TPM buckets), `inference:reply:<id>` + `inference:notify:<id>` (online Pub/Sub wakeup), `evo:record:<key>` (1h replay proxy cache) |

---

## 3. Subsystem Deep Dive

### 3.1 Online Gateway & Memory-Safe Collector (`cmd/gateway`, `internal/collector`, `internal/configcenter`)

- **Hot-Path Isolation**: Requests stream through `gateway` using a `sync.Pool` of 16 KiB buffers and a shared `http.Transport` (`MaxIdleConns=4096`, `MaxIdleConnsPerHost=2048`). Full-traffic metrics (`requests`, `failed`, `latency_ms`, `ttft_ms`, `tool_calls`, `tool_errors`) are recorded **before** trace sampling so canary decisions never suffer sampling bias.
- **Dual Lock-Free Rings & Byte Budget**: Trace capture uses two typed Vyukov bounded MPMC ring buffers (`high` and `normal`, 4,096 slots each) and a hard atomic memory budget (`COLLECTOR_BUDGET_BYTES`, default `256 MiB`). The top `10%` is reserved exclusively for high-priority anomalies (HTTP/tool errors, `latency >= SLOW_THRESHOLD`, or negative user feedback).
- **Adaptive Tail Sampling**: At `Capture.Finish`, high-priority events are always retained (`100%`). Normal traces are deterministically hashed by `trace_id` against a piecewise retention curve: `100%` up to `60%` fill → linear drop to `20%` at `70%` → linear drop to `0%` at `90%`.
- **Object Offload & Framed WAL**: Individual fields over `64 KiB` stream into MinIO (`bodies/...`) so Kafka records stay safely below the `900 KiB` cap. If Kafka is unreachable, failed batches spill into crash-safe length-prefixed binary WAL segments (`512 MiB` cap, `128 MiB` high reserve; high-priority appends evict queued normal segments) and replay automatically every 1 second.

### 3.2 Three-Tier Deterministic Replay Proxy (`cmd/replay-proxy`, `internal/proxy`)

```mermaid
flowchart TD
    Req["POST /tools/{name}<br/>X-Replay-Mode: replay"] --> Norm["Strip Volatile Fields<br/>Compute Exact SHA-256 + Business Key + Tokens"]
    Norm --> L1{"L1 Exact Match?<br/>(tool + exact_hash + occurrence)"}
    L1 -->|Yes| HitL1["Return Sealed Response<br/>X-Replay-Source: L1<br/>(in-memory sync.Map -> Redis -> MinIO)"]
    L1 -->|No| RO{"Policy: read_only?"}
    RO -->|No| WriteMock["Return Safe Mock<br/>X-Replay-Source: mock_write<br/>(Zero Live Side Effects)"]
    RO -->|Yes| L2Biz{"L2 Business Key Unique Match?"}
    L2Biz -->|Yes| HitL2B["Return Sealed Response<br/>X-Replay-Source: L2 (L2_biz)"]
    L2Biz -->|No / Ambiguous| L2Sim{"L2 Jaccard >= l2_min_similarity?"}
    L2Sim -->|Yes| HitL2S["Return Sealed Response<br/>X-Replay-Source: L2 (L2_sim)"]
    L2Sim -->|No| L3Read["L3 Live Read + Backfill<br/>Check live-cache/ -> Call Live Tool -> Cache<br/>X-Replay-Source: live_read"]
```

- **Record vs. Seal Consistency**: `Record` acquires a shared PostgreSQL advisory lock (`pg_advisory_xact_lock_shared`) while `Seal` acquires an exclusive lock (`pg_advisory_xact_lock`) keyed by recording set name, guaranteeing zero concurrent recordings are dropped when freezing an immutable manifest.
- **Zero-RTT Hot Cache**: Once sealed, immutable case indexes and responses are cached inside `cachedManifest` (`sync.Map`) in proxy memory, avoiding redundant Redis round trips and JSON unmarshaling (never caching mutable `draft/` or `live-cache/`).

### 3.3 Distributed Evaluation Scheduler & Step State Machine (`cmd/scheduler`, `cmd/worker`, `internal/scheduler`, `internal/engine`)

Each evaluation case executes as a durable multi-step state machine in PostgreSQL:

- **Step `0`**: Initial planning LLM call (`WAITING_LLM`).
- **Steps `1 .. N`**: Sequential tool replay calls via `replay-proxy`.
- **Step `N + 1`**: Post-tool synthesis LLM call (`WAITING_LLM`).
- **Step `N + 2`** *(optional)*: Hardened Kubernetes sandbox code assertion.
- **Final step**: Deterministic rule oracle (regex, JSON Schema, exact match) followed by optional LLM-as-a-Judge (`WAITING_LLM`, separate `judge_tokens` accounting).

```mermaid
stateDiagram-v2
    [*] --> PENDING : Scheduler expands eval_job
    PENDING --> RUNNING : Worker Claim (FOR UPDATE SKIP LOCKED)<br/>attempt_id++, 30s PG lease
    RUNNING --> WAITING_LLM : Outbox Wait (Fencing CAS)<br/>published=false, wait_deadline
    WAITING_LLM --> RUNNING : Worker Resume on Kafka reply<br/>(attempt_id + step + wait_id match)
    RUNNING --> PENDING : Retry / Dead Worker (6s etcd) / Lease Expired (30s PG)<br/>attempt_id++, retries++ (max 2)
    WAITING_LLM --> PENDING : Wait deadline exceeded<br/>attempt_id++, retries++ (max 2)
    RUNNING --> SUCCEEDED : Finish (Fencing CAS) -> Upsert eval_results
    RUNNING --> FAILED : Max retries exhausted or fatal rule error
    WAITING_LLM --> FAILED : Max retries exhausted
    SUCCEEDED --> [*]
    FAILED --> [*]
```

- **Fencing Token CAS**: Every state mutation (`Advance`, `Wait`, `Finish`, `Retry`) checks `task_id AND attempt_id AND current_step AND worker_id AND status = 'RUNNING' AND lease_expire_at > clock_timestamp()`. Any zombie worker whose lease expired sees `RowsAffected() == 0` and cannot corrupt newer attempts.
- **Transactional Outbox**: Transitioning to `WAITING_LLM` writes `wait_request` atomically inside PostgreSQL (`published = false`). The `scheduler` leader sweeps unpublished rows every `200 ms`, produces to `llm.req.eval.<model>`, and marks `published = true`, preventing crash gaps between DB commit and Kafka delivery.

### 3.4 Async Pull Inference Bus (`cmd/model-consumer`, `internal/inference`)

- **Physical Per-Model Isolation**: Each registered model runs its own goroutine pool reading `llm.req.online` (filtered by model) and `llm.req.eval.<model>`. Throttling or slowing one model cannot fill buffers or stall another model.
- **9:1 Guaranteed-Floor Fair Slots**: `FairSlotScheduler` enforces `MODEL_TOTAL_SLOTS` (default `100`) and `MODEL_ONLINE_MAX_SLOTS` (default `90`), guaranteeing `eval` a `10`-slot floor under sustained online pressure while allowing `eval` to borrow `100%` of slots whenever `online` is idle.
- **Distributed Redis Lua Dual Token Buckets**: `dualTokenBucketScript` refills continuous RPM and TPM buckets using Redis `TIME` (eliminating fixed-minute boundary spikes) and reserves 1 second of burst headroom (`rpm - rpm/60`) so network transit jitter does not trigger upstream HTTP 429s.
- **Online Reply Wakeup**: `gateway` subscribes to Redis Pub/Sub channel `inference:notify:<req_id>` *before* producing to Kafka, closing the race window with a single cache check on `inference:reply:<req_id>`.

### 3.5 Hardened Kubernetes Sandbox Pool & KEDA (`internal/sandbox`, `deploy/k8s/`)

- **One-Shot Warm Pool**: `scheduler` reconciles `SANDBOX_CAPACITY` pre-warmed pods via a namespace/label-scoped `SharedInformer` and reaps expired/orphaned pods via `evohelix.io/lease-until` annotations.
- **Optimistic Concurrency Leasing**: Workers select ready pods from their local Informer cache and claim exclusive ownership via a Kubernetes `Update` carrying `resourceVersion`. Conflicts (`409 Conflict`) retry seamlessly against the next warm pod.
- **Destroy-on-Exit**: After executing `python /opt/evohelix/run.py` over WebSocket/SPDY `pods/exec`, the worker immediately deletes the pod (`GracePeriodSeconds: 0`, UID precondition) so no state leaks across tasks.
- **Dual-Trigger KEDA Scaling**: `deploy/k8s/scaler.yaml` scales `eval-worker` `0 → 8 → 0` when either PostgreSQL has `PENDING`/`RUNNING` tasks OR Kafka `llm.reply.events` partitions `2,3` (eval replies) have consumer lag.

### 3.6 Self-Evolution & Dual-Path Canary Release (`cmd/canary-controller`, `internal/evolution`, `internal/release`)

- **Badcase Mining & Leak-Free Split**: `internal/evolution` queries ClickHouse for errors, slow requests, and `thumbs_down` feedback, redacts phones/API keys/JWTs/Bearer tokens via `maskPII`, and hashes normalized inputs (`crc32 % 5 == 0`) into a ~20% example set and ~80% held-out regression set. Pluggable strategies (`few_shot` or `llm_diff`) synthesize versioned candidate configs.
- **Paired 4-Metric Offline Gate**: Both baseline and candidate jobs execute on the identical frozen dataset and recording set. Passing requires strict improvement on `primary_metric`, zero regressions on `pass_rate`, `tool_error_rate`, and `p99_latency_ms`, and `avg_agent_tokens` strictly under `+10%` (`10 * cand < 11 * base`) with `judge_tokens` tracked independently.
- **Stepped Rollout & Dual-Path Rollback**:
  - **Session-Sticky Routing**: Gateways hash `crc32(session_id) % 100 < canary_ratio` through `5% → 25% → 50% → 100%` (with optional `manual_at` gate).
  - **Fast Path (`≤ 5s` E2E)**: Gateways push completed 1-second full-traffic buckets to `POST /gateway-seconds`. Three consecutive complete 1-second buckets with `≥ 50` candidate samples and `> 20%` error rate trigger immediate rollback via etcd `generation` CAS.
  - **Slow Path (`≤ 3s` post-trip convergence)**: Once per second over a 30-second Prometheus sliding window, sustained candidate error regression (`>= 5%` and `> control + error_tolerance`) or P99 latency degradation (`> control * (1 + latency_tolerance)`) for `consecutive` checks triggers rollback.

---

## 4. End-to-End W3C Trace Linkage

Every request propagates W3C `traceparent` across HTTP headers (`otelhttp`), Kafka record headers (`internal/bus`), collector WAL frames (`internal/collector/wal.go`), ClickHouse `traces`, MinIO `bodies/` offloads, replay proxy `X-Source-Trace`, and evaluation task spans (`source.trace_id`). This allows a single production `trace_id` to link an online failure all the way to its mined regression case, replay recording, and canary release.

---

## Further Reading

Explore the concrete engineering trade-offs behind each subsystem in the [Architecture Decision Records (ADRs)](./adr/README.md).
