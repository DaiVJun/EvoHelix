# ADR-0002: Three-Tier Deterministic Replay Proxy & Advisory-Locked Sealing

- **Status:** Accepted
- **Date:** 2026-11-28
- **Components:** `internal/proxy`, `cmd/replay-proxy`

## Context

Evaluating new prompts or models against historical agent trajectories requires replaying external tool calls (order lookups, DB queries, payment/refund APIs). Naive replay breaks in three ways:

1. **Prompt parameter drift:** Even minor prompt edits alter non-semantic fields (`nonce`, `timestamp`, phrasing), causing strict exact-hash replay caches to drop to `0%` hit rate.
2. **External write side effects:** Falling back to live backends for non-idempotent tools (`write`, `refund`) corrupts production state during offline regression tests.
3. **Record-vs-Seal race conditions:** Freezing a recording set (`Seal`) while concurrent traffic is still recording (`Record`) across proxy replicas can silently omit accepted recordings from the sealed manifest.

## Decision

We implement a dedicated HTTP `replay-proxy` (`internal/proxy`) with three-tier resolution, explicit read/write policies, advisory-locked sealing, and immutable in-memory caching:

1. **Policy-driven normalization (`internal/proxy/policy.go`):** Each tool declares `read_only`, `volatile_fields` (default `nonce`, `timestamp`, `trace_id`, `request_id`), `business_keys`, `l2_min_similarity`, and `safe_mock`. Volatile fields are stripped recursively before hashing.
2. **Three-tier matching (`internal/proxy/replay.go`):**
   - **L1 (`L1`):** Exact SHA-256 of canonical normalized JSON + `(tool, occurrence)`.
   - **L2 (`L2_biz`, `L2_sim`) — read-only tools only:** Structured SHA-256 over `business_keys` (rejecting ambiguous parameter families that map distinct recorded hashes to the same business key), followed by token-level Jaccard similarity (`>= l2_min_similarity`).
   - **L3 Read/Write Split:** Non-read-only tools (`read_only: false`) return `safe_mock` (`L3_write_mock`) and **never** contact live backends. Read-only tools execute a live read (`L3_live_read`) and backfill `live-cache/` for deterministic reuse across subsequent paired runs.
3. **PostgreSQL transaction advisory locks (`NewPGSetLocker`):** `Record` holds `pg_advisory_xact_lock_shared(171902, hashtext(set))`; `Seal` acquires exclusive `pg_advisory_xact_lock(171902, hashtext(set))` before scanning `draft/` and creating `recordings/<b64(set)>/index` via S3 conditional put (`If-None-Match: *`).
4. **Immutable sealed-set `sync.Map` caching (`cachedManifest`):** Because sealed manifests, per-case indexes, and response objects are immutable once created, the proxy caches decoded `[]recordedEntry` and `Response` structs in process memory (`sync.Map`) layered over Redis (1h TTL) and MinIO—never caching mutable `draft/` or `live-cache/`.

## Alternatives Considered

- **Strict exact-hash replay only:** Rejected because benign prompt rewording or extra query parameters produced `0.0%` hit rate in drift tests (`M3`).
- **Embedding-based semantic retrieval for L2:** Rejected on the hot path because vector inference adds tens of milliseconds, introduces non-deterministic thresholds, and requires external GPU/vector infrastructure; structured business keys + sorted-token Jaccard cover parameter drift deterministically in sub-millisecond latency.
- **S3/MinIO-only optimistic sealing without a lock:** Rejected because MinIO object listing is not atomic with concurrent `draft/` writes; PG advisory locks require zero extra tables and serialize cleanly across stateless proxy replicas.

## Consequences & Trade-offs

- **Positive:** Zero live write side effects (`0` live writes across all replay runs); `100%` deterministic regression across repeated runs; `11×` faster warm L1 latency after sealed in-memory caching.
- **Trade-off:** Tool policies (`read_only`, `business_keys`, `safe_mock`) must be curated accurately by service owners; `cachedManifest` currently keeps the most recently active sealed set (`atomic.Pointer[cachedManifest]`), so workloads switching rapidly across many simultaneous sets fall back to Redis until upgraded to a bounded LRU.

## Verification

Audited in `M3` (`bench/results/REPORT.md`):

- **Throughput & Latency:** `21,305 QPS` at `c=128` (`0` errors); warm server L1 P50 **`0.077 ms`** (`99.95% < 1 ms`); L2 P99 dropped `76%–81%` (`0.41 / 0.34 ms`).
- **Drift & Determinism:** Prompt parameter drift recovered `0.0% → 100.0%` (`L1=2000`, `L2_biz=2000`, `L2_sim=2000`, `L3=0`); ambiguous business-key family cleanly routed to L3 live read; 3-round variance `0.0`; `0` live write calls.
- **Record vs. Seal Consistency:** `16/16` concurrent accepted recordings present in the sealed manifest (`0` missing).
- **End-to-End Speedup:** 2,000-case regression completed in `4.20 s` median (`249.4×` vs `1,048.12 s` serial baseline; `15.52×` net replay speedup vs 16-way direct).
