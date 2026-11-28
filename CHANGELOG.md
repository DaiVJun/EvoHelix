# Changelog

All notable changes to **EvoHelix** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- **Documentation Suite**: Added complete three-layer open-source documentation structure (`README.md`, `README_zh.md`, `CONTRIBUTING.md`, `CHANGELOG.md`, `SECURITY.md`, `.github/` templates, Diataxis-aligned `docs/` with 6 ADRs, API/CLI/Metrics references, and benchmark overview).
- **Online Gateway & Memory-Safe Collector (`cmd/gateway`, `internal/collector`, `internal/configcenter`)**:
  - OpenAI-compatible SSE streaming pass-through with `sync.Pool` 16 KiB stream buffers and W3C Trace Context (`traceparent`) propagation.
  - Dual Vyukov lock-free MPMC ring buffers (`high` / `normal`), atomic `256 MiB` byte budget with `10%` high-priority reserve, adaptive memory-fill tail sampling, `>64 KiB` MinIO streaming offload, and crash-safe framed binary WAL (`512 MiB` cap, `128 MiB` high reserve).
  - Session-sticky canary routing (`crc32 % 100`) backed by etcd Watch with local stable snapshot fallback and automatic `ErrCompacted` recovery.
- **Deterministic Record-and-Replay Proxy (`cmd/replay-proxy`, `internal/proxy`)**:
  - Three-tier matching: L1 normalized exact SHA-256, L2 structured business-key + Jaccard similarity fallback, and L3 read/write split (`safe_mock` for write tools, cached live read with backfill for read-only tools).
  - PostgreSQL transaction advisory locks (`pg_advisory_xact_lock_shared` / `pg_advisory_xact_lock`) ensuring zero missing recordings across concurrent `Record` and `Seal` calls.
  - Immutable sealed-set in-memory `sync.Map` caching layered over Redis and MinIO.
- **Distributed Evaluation Scheduler & Engine (`cmd/scheduler`, `cmd/worker`, `internal/scheduler`, `internal/engine`)**:
  - etcd leader election for single-active job expansion, lease recovery, outbox publishing, and sandbox pool reconciliation.
  - PostgreSQL step-based state machine (`PENDING` → `RUNNING` → `WAITING_LLM` → `SUCCEEDED`/`FAILED`) with `FOR UPDATE SKIP LOCKED`, monotonic `attempt_id` Fencing Token CAS, and Transactional Outbox.
  - Two-layer liveness leases (etcd `6s` node lease + PG `30s` step lease) and `SIGTERM` graceful worker drain.
- **Async Pull Inference Bus (`cmd/model-consumer`, `internal/inference`, `internal/model`)**:
  - Per-model physically isolated Kafka topics (`llm.req.online`, `llm.req.eval.<model>`, `llm.reply.events` split across partitions `[0,1]` online / `[2,3]` eval).
  - Distributed Redis Lua continuous dual RPM/TPM token buckets with 1-second transit-jitter headroom.
  - `9:1` guaranteed-floor weighted fair slot scheduler (`FairSlotScheduler`) with `100%` idle slot borrowing and Redis Pub/Sub online reply wakeup.
- **Hardened Kubernetes Sandbox Pool & KEDA (`internal/sandbox`, `deploy/k8s/`)**:
  - `SharedInformer`-backed one-shot Warm Pod Pool using Kubernetes `resourceVersion` CAS leasing and TTL orphan reaping.
  - Hardened container defaults: non-root UID/GID `1000`, read-only rootfs, dropped `ALL` capabilities, `RuntimeDefault` seccomp, `64 MiB` `/tmp` `emptyDir`, deny-all egress `NetworkPolicy`, and `LimitRange` (`128 MiB` / `500m` CPU).
  - KEDA `ScaledObject` with PostgreSQL (`PENDING`/`RUNNING` count) and Kafka (`llm.reply.events` partitions `2,3` lag) dual triggers for `0→N→0` scaling.
- **Self-Evolution & Dual-Path Canary Release (`cmd/canary-controller`, `internal/evolution`, `internal/release`)**:
  - ClickHouse badcase mining (`cmd/trace-ingester` + `internal/evolution`), PII redaction, deterministic 20/80 train/regression split, and pluggable `few_shot` / `llm_diff` evolution strategies.
  - Paired 4-metric offline quality gate (`pass_rate`, `tool_error_rate`, `avg_agent_tokens < +10%`, `p99_latency_ms`) with strict Agent vs Judge token separation.
  - Stepped `5→25→50→100%` canary rollout with fast-path (`3×1s` buckets, `≥50/s`, `>20%` err) and slow-path (`30s` Prometheus sliding window) automatic circuit breaking.
- **Observability & Benchmark Suite (`deploy/`, `bench/`)**:
  - Prometheus (`1s` scrape across 7 jobs) and provisioned Grafana 15-panel `EvoHelix` dashboard.
  - Full-scale `M0–M8` automated benchmark & chaos verification suite (`bench/run.py` + stdlib `bench/loadgen`) with audited results in `bench/results/REPORT.md`.

### Fixed

- **Per-request `http.Transport` connection leak (`internal/model/client.go`)**: Replaced per-call client instantiation with a `sync.OnceValue` shared HTTP client (`MaxIdleConns=4096`, `MaxIdleConnsPerHost=2048`), recovering hot-path throughput `22.9×` (`745 → 17,031 QPS`) and eliminating M2 502 errors.
- **False-full drops under ring contention (`internal/collector/ring.go`)**: Replaced third-party ring buffer `Offer` with a typed Vyukov bounded MPMC sequence ring buffer, bringing high-priority anomaly capture to `100.00%` (`1,029/1,029`) with `0` `queues_full` drops.
- **Hot L1/L2 double Redis RTT (`internal/proxy/replay.go`)**: Cached immutable sealed case entries and responses in `cachedManifest` (`sync.Map`), reducing warm server L1 P50 latency `11×` (`0.840 → 0.077 ms`) and increasing 128-concurrency throughput to `21,305 QPS`.
- **Burst-drain transit-jitter HTTP 429s (`internal/inference/quota.go`)**: Reserved 1-second burst headroom in the Redis Lua dual token bucket while keeping full steady refill rates, eliminating upstream 429s (`0 / 83,495`, `99.98%` RPM utilization).

[Unreleased]: https://github.com/Tsubaki-01/EvoHelix/commits/main
