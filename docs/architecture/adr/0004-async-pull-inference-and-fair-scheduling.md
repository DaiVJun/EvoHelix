# ADR-0004: Per-Model Kafka Isolation, Redis Lua Dual Buckets & 9:1 Fair Slots

- **Status:** Accepted
- **Date:** 2026-11-28
- **Components:** `internal/inference`, `internal/model`, `cmd/model-consumer`

## Context

EvoHelix routes both latency-sensitive **online** traffic and high-volume **offline evaluation** bursts to heterogeneous LLM providers (`gpt4o`, `vllm-qwen`, etc.) that enforce strict per-minute RPM and TPM quotas. Direct push calls from gateways and workers suffer four failure modes:

1. **Noisy-neighbor cross-model starvation:** A slow or heavily throttled model occupies shared worker threads and Kafka consumer prefetch buffers, stalling healthy models.
2. **Evaluation flooding online traffic (or starving eval completely):** Strict priority starves evaluation jobs during peak hours, while unshaped FIFO lets a 2,000-case eval job blow up online latency.
3. **Fixed-window boundary spikes & upstream HTTP 429 storms:** Minute-boundary counters (`INCR` + `EXPIRE 60`) permit 2× burst spikes across window edges, triggering provider 429 backoff cascades.
4. **Long-request vs. short-request head-of-line skew:** Without admission shaping and token-aware reservation, large prompts distort queueing predictability.

## Decision

We introduce an asynchronous pull-based inference bus (`cmd/model-consumer`, `internal/inference`):

1. **Physically isolated per-model topics & pools:** Evaluation traffic writes to dedicated per-model Kafka topics (`llm.req.eval.<model>`), while online traffic writes to `llm.req.online`. `model-consumer` runs an independent goroutine pool (`runModel` → `scheduleModel`) per registered model so a 90% throttle on `gpt4o` never touches `vllm-qwen`.
2. **Dedicated reply partitions (`llm.reply.events`):** Online replies hash onto partitions `[0, 1]` and eval replies onto partitions `[2, 3]`, ensuring KEDA scales `eval-worker` exclusively on evaluation reply lag without false triggers from online traffic.
3. **Guaranteed-floor 9:1 weighted fair slot scheduler (`FairSlotScheduler`):** Each model pool enforces `MODEL_TOTAL_SLOTS` (default `100`) and `MODEL_ONLINE_MAX_SLOTS` (default `90`). Under contention, `online` and `eval` take `9:1` weighted turns with `10` slots reserved as a non-starvable eval floor; whenever `online` is idle, `eval` elastically borrows `100%` of all `100` slots.
4. **Continuous Redis Lua dual RPM/TPM token buckets (`internal/inference/quota.go`):** `dualTokenBucketScript` uses the Redis server microsecond clock (`TIME`) to continuously refill both request and token buckets atomically (`HSET`/`HMGET`), returning `0` on admission or the exact millisecond sleep duration. To absorb container/network transit jitter when initial burst capacity drains, the bucket cap reserves 1 second of burst headroom (`rpm - rpm/60` when `rpm > 60`) while keeping the steady refill rate at `100%` (`rpm / 60`).
5. **Race-free online wakeup (`internal/inference/bus.go`):** Gateways using `?transport=queue` subscribe to Redis Pub/Sub channel `inference:notify:<id>` *before* producing to Kafka, followed by an immediate cache check on `inference:reply:<id>` and a 1s fallback poll.

## Alternatives Considered

- **Shared single evaluation Kafka topic across all models:** Rejected because consumer pause/backpressure on a throttled model blocks head-of-line partitions containing healthy models' requests.
- **In-memory local rate limiters per `model-consumer` replica:** Rejected because scaling `model-consumer` horizontally splits quota enforcement and overshoots upstream provider limits.
- **Fixed-minute Redis counters (`INCR`/`INCRBY`):** Rejected because boundary bursts trigger upstream 429s; continuous Lua token buckets smooth admission across every millisecond.

## Consequences & Trade-offs

- **Positive:** Near-zero upstream HTTP 429s at ~100% steady RPM utilization; zero cross-model interference; mathematically predictable 9:1 contention sharing with 100% idle utilization; zero-allocation scheduler core (`5.01 ns/op, 0 allocs/op`).
- **Trade-off:** Adds one Kafka hop + one Redis Lua RTT for queued requests (hence online SSE streaming continues to use direct pass-through by default while `?transport=queue` supports non-streaming queued calls); requires pre-creating `llm.req.eval.<model>` for every model ID because auto-topic-creation is disabled.

## Verification

Audited in `M0` and `M4` (`bench/results/REPORT.md`):

- **M0 Microbench:** `FairSlotScheduler` executes in `5.01–5.24 ns/op`, **`0 B/op`, `0 allocs/op`**.
- **M4 Distributed Quotas:** **`0 / 83,495` (`0.000%`)** HTTP 429s after adding the 1-second burst headroom (down from `2 / 48,357` pre-fix), sustaining `99.98%–99.99%` steady-state RPM utilization.
- **M4 Physical Isolation:** Throttling `gpt4o` by 90% (`100 → 10 QPS`) left `vllm-qwen` at `100.00 → 100.01 QPS` (`-0.011%` attenuation, target `< 5%`).
- **M4 Fairness & Borrowing:** Under equal contention `online 414 : eval 46` (`10.00%` eval share); `100.0%` idle borrowing; all 4 quadrants (`online/eval × short/long`) completed with `0` timeouts and matched short/long P95 wait (`9.72s vs 9.72s`, `28.79s vs 28.20s`).
