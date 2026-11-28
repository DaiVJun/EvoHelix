# ADR-0006: Paired 4-Metric Offline Gate & Fast/Slow Dual-Path Canary Rollback

- **Status:** Accepted
- **Date:** 2026-11-28
- **Components:** `internal/release`, `internal/configcenter`, `internal/evolution`, `cmd/canary-controller`

## Context

Auto-evolving prompts or few-shot memories from production badcases can easily introduce subtle regressions: higher token bills (+20% verbose answers), degraded tool reliability, slower P99 tail latency, or catastrophic online errors. Relying solely on Prometheus scraping for rollback creates a 15–30s blind spot during fatal outages, whereas relying solely on 1-second counters causes false rollbacks on brief 2-second blips or misses gradual latency drift.

## Decision

We implement a **three-stage release safety funnel** in `canary-controller` and `gateway`:

1. **Leak-free evolution & Paired 4-Metric Offline Gate (`internal/evolution`, `internal/release/gate.go`):**
   - Mined ClickHouse badcases undergo regex PII/secret redaction (`maskPII`) and deterministic hashing (`crc32 % 5 == 0`) into ~20% generation examples and ~80% held-out regression cases.
   - `POST /releases` atomically creates paired `baseline` and `candidate` eval jobs on the identical frozen dataset and model.
   - `EvaluateGate` enforces strict improvement on `primary_metric`, non-regression on `pass_rate`, `tool_error_rate` (exact integer cross-multiplication `cand.Errors * base.Calls` vs `base.Errors * cand.Calls`), and `p99_latency_ms`, plus a strict `< +10%` token ROI guardrail (`10 * cand.Tokens < 11 * base.Tokens`). `agent_tokens` and `judge_tokens` are persisted separately so LLM-as-a-Judge overhead never distorts agent token ROI.
2. **Session-sticky stepped routing with etcd resilience (`internal/configcenter/routing.go`):**
   - `canary-controller` advances traffic `5% → 25% → 50% → 100%` (with optional `manual_at` hold) by writing `/evohelix/config/route` via etcd `ModRevision` + monotonic `generation` CAS (fencing out-of-order writes).
   - Gateways hash `crc32(session_id) % 100 < canary_ratio` so multi-turn conversations stay pinned to one version.
   - Gateways atomically persist `STABLE_SNAPSHOT` on disk (surviving etcd outages and cold boots) and explicitly detect `rpctypes.ErrCompacted` to trigger full reload and watch rebuild (`evohelix_config_watch_compacted_total`).
3. **Fast/Slow Dual-Path Automatic Rollback (`internal/release/breaker.go`, `internal/release/rollout.go`):**
   - **Fast path (fatal errors, `<= 5s` E2E):** Gateways aggregate pre-sampling counts in a 64-slot 1-second ring and push completed seconds to `POST /gateway-seconds`. When all participating gateways report **3 consecutive complete 1-second buckets** with `>= 50` candidate samples and `> 20%` error rate, the controller immediately rolls back to `stable` (`ratio = 0`). Requiring 3 consecutive complete buckets prevents false trips from transient 1–2s blips.
   - **Slow path (mild error & P99 regressions, `<= 3s` post-trip convergence):** Once per second after a 30s post-convergence warmup, the controller queries Prometheus (`30s` sliding window) comparing `candidate` against `control` on request error rate (`>= 5%` floor and `> control + error_tolerance`), tool error rate, and P99 latency (`> control * (1 + latency_tolerance)`). Reaching `consecutive` (default `2`) hits triggers rollback.
   - **Single active release lock:** PostgreSQL unique partial index `idx_config_releases_one_active` enforces at most one release in `('CANARY', 'ACTIVATING', 'ROLLING_BACK')` at a time.

## Alternatives Considered

- **Prometheus-only rollback:** Rejected because scrape + sliding-window lag makes sub-5s fatal rollback unreliable.
- **Fast-path only rollback:** Rejected because 1-second counters cannot accurately detect mild 5–10% error creep or histogram-based P99 latency drift without excessive false positives.
- **Random per-request canary splitting:** Rejected because switching prompts mid-conversation breaks multi-turn coherence and invalidates per-session UX metrics.

## Consequences & Trade-offs

- **Positive:** Prevents regressive or token-bloated candidates from ever reaching production; limits initial blast radius to `5%` with `100%` session stickiness; achieves `< 4s` fatal rollback with `0%` false trips on 2s spikes; survives etcd outages and compaction transparently.
- **Trade-off:** Gateways must be listed accurately in `GATEWAY_INSTANCES` so convergence and fast-path quorum know which replicas participate; fast-path requires `>= 50 req/s` candidate traffic (low-QPS services rely on the 30s slow path).

## Verification

Audited in `M7` (`bench/results/REPORT.md`):

- **Offline Gate & Token ROI:** `11/11` checks PASS (`+9.9%` passed, `+10.0%` rejected); Agent (`18`) and Judge (`42`) tokens strictly isolated.
- **Stepped Rollout & Stickiness:** `5%` first stage, `100%` session stickiness, `25%` `manual_at` gate and `< 200` `min_samples` hold `100%` enforced.
- **Fast-Path Fatal Rollback:** **`3.735 s` E2E** (`detection 3.534 s`, `trip→etcd 16.7 ms`, `trip→last_gw 202 ms`); `0` false trips over 35s quiet window under 2s 30% error spike.
- **Slow-Path Mild & P99 Rollback:** Post-trip convergence **`0.438 s`** (10% mild error) and **`0.380 s`** (+100ms P99).
- **etcd Fault Drills:** `100/100` requests available during etcd pause; cold `STABLE_SNAPSHOT` boot PASS; watch rebuilt cleanly on `ErrCompacted` (`compacted_total 0→1`); hot reload **`0.266 s`**.
