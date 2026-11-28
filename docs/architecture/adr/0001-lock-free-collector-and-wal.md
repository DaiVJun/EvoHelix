# ADR-0001: Dual Lock-Free Vyukov Ring Collector, Byte Budget & Framed WAL

- **Status:** Accepted
- **Date:** 2026-11-28
- **Components:** `internal/collector`, `cmd/gateway`

## Context

Online Agent gateways handle thousands of concurrent long-lived SSE streams with arbitrarily large prompts and tool outputs. Capturing traces for offline replay and self-evolution introduces four hazards:

1. **Hot-path latency & blocking:** Synchronous Kafka writes or lock contention on a shared capture queue directly inflate online P99 / TTFT.
2. **Unbounded memory blowups (OOM):** Counting only queued *items* ignores payload sizes—1,000 concurrent 128 KiB tool payloads consume 128 MiB even when queue length looks small.
3. **Dropping rare high-value badcases:** Under burst load or Kafka outages, FIFO queues drop critical errors and slow traces alongside mundane normal traffic.
4. **Oversized Kafka records:** Payloads exceeding Kafka's 1 MiB message limit cause entire partition batches to fail.

## Decision

We implement a memory-bounded, non-blocking collector (`internal/collector`) composed of five mechanisms:

1. **Dual typed Vyukov lock-free MPMC ring buffers (`internal/collector/ring.go`):** Separate `high` and `normal` rings (`4,096` slots each) with cache-line padded `head`/`tail` counters (`[56]byte` padding). Producers never block; full rings increment `queues_full` drops and release pooled memory immediately.
2. **Atomic byte-level memory budget (`COLLECTOR_BUDGET_BYTES`, default `256 MiB`):** Every 4 KiB pooled block (`blockPool`) and encoded record charges/releases `used` via lock-free CAS. Normal events cap at `90%` of budget, reserving the top `10%` exclusively for high-priority anomalies (errors, `latency >= SLOW_THRESHOLD`, negative feedback).
3. **Adaptive memory-fill tail sampling (`internal/collector/capture.go`):** At `Finish`, high-priority traces are retained at `100%`. Normal traces hash `trace_id` against fill ratio (`<=60% → 100%`, `60–70% → 100..20%`, `70–90% → 20..0%`, `>=90% → 0%`).
4. **Object-store offloading & poison-pill batch isolation:** Any field over `64 KiB` streams directly to MinIO (`bodies/<event_id>/<field>`). If combined inline fields exceed `900 KiB`, excess bodies offload before Kafka encoding. `KafkaSink` uses `acks=1`, LZ4, `20 ms` linger, and retries `MessageTooLarge`/`InvalidRecord` items individually so one bad record cannot poison a batch.
5. **Crash-safe framed binary WAL (`internal/collector/wal.go`):** Failed Kafka writes spill atomically (`writing.tmp` → `fsync` → `os.Rename`) into `1 MiB` framed segments (`12`-byte big-endian header: key/traceparent/value lengths) capped at `512 MiB` with `128 MiB` high-priority reserve. High-priority appends evict queued normal segments when full; a background goroutine replays high segments first every 1 second.

## Alternatives Considered

- **Go buffered `chan *Capture`:** Rejected because Go channels use an internal mutex that contends under high multi-core submission and offers no clean priority separation or byte-level accounting.
- **Third-party `Workiva/go-datastructures/queue.RingBuffer`:** Initially tried, but stress testing in `M2` caught spurious `Offer` false-full drops (`3–4` lost anomalies out of `1,029`) under CAS contention even when the queue was nearly empty. Replaced with a 64-line typed Vyukov sequence ring buffer, eliminating false-full drops completely and removing interface boxing allocations.
- **Head-based sampling:** Rejected because errors, slow tool calls, and thumbs-down feedback are only known *after* execution finishes.

## Consequences & Trade-offs

- **Positive:** Strict memory ceiling prevents gateway OOM under 1,000+ slow SSE streams; `100%` high-priority anomaly capture even during Kafka outages; negligible hot-path overhead.
- **Trade-off:** Normal traffic traces are shed smoothly above 60% memory fill; WAL durability relies on local gateway disk (`WAL_DIR`) and does not replicate across gateway pods if a host disk is destroyed while Kafka is down.

## Verification

Audited in `M0`, `M1`, and `M2` (`bench/results/REPORT.md`):

- **M0 (16-CPU):** `CollectorOptimized` runs at `2,901 ns/op` (`-30.6%` time, `-26.1%` bytes vs Naive); WAL append `97.3–101.5 MB/s`, replay `346.7–390.7 MB/s`.
- **M1:** Paired `AB/BA` collector overhead `ΔP99 = +0.330 ms` at `1,235 QPS` (`gc_cpu_fraction 0.13%–0.64%`).
- **M2:** 1,000 active 5s SSE streams (`108,000` reqs, `0` errors) + 10s Kafka pause + 3×512 KiB payloads: **`1,029 / 1,029 (100.00%)`** anomaly capture, `0` `queues_full` drops, peak buffer `176.27 / 256 MiB` and `28.86 / 32 MiB`, WAL replayed `100%` to `0 B`.
