# ADR-0003: PostgreSQL Step State Machine, Fencing Token CAS & Transactional Outbox

- **Status:** Accepted
- **Date:** 2026-11-28
- **Components:** `internal/scheduler`, `internal/engine`, `deploy/sql/postgres.sql`

## Context

An offline evaluation job may span thousands of multi-step agent trajectories, each involving multiple LLM calls, tool replays, sandbox code executions, and LLM-as-a-Judge scoring. Running these steps across autoscaled, preemptible worker replicas creates classic distributed-systems hazards:

1. **Long-tail stragglers:** Static sharding leaves idle workers waiting on one slow partition.
2. **Crash mid-trajectory & dual-write gaps:** If a worker commits `WAITING_LLM` to PostgreSQL and crashes before producing to Kafka, the task hangs indefinitely; if it produces to Kafka before DB commit, the reply arrives before the task expects it.
3. **Zombie workers (split-brain writes):** A GC-paused or network-partitioned worker whose lease expired can wake up and overwrite results produced by a newly scheduled replica.
4. **Slow failure detection vs. false timeouts:** Waiting 30+ seconds to detect a `kill -9` worker slows failover, while setting a short 5-second step timeout kills legitimate tool/sandbox steps.

## Decision

We model evaluation execution as a **durable PostgreSQL step state machine** coordinated by an etcd-elected `scheduler` leader (`internal/scheduler`, `internal/engine`):

1. **Dynamic work stealing (`FOR UPDATE SKIP LOCKED`):** Workers claim one `PENDING` task at a time via `Claim`, preventing head-of-line skew and lock contention across replicas.
2. **Monotonic Fencing Token CAS (`attempt_id`):** Every `Claim`, `Retry`, `Release`, or `Recover` increments `attempt_id`. Every state write (`Advance`, `Wait`, `Finish`, `Retry`) enforces `ownerGuard`:
   ```sql
   WHERE task_id = $1 AND attempt_id = $2 AND current_step = $3
     AND worker_id = $4 AND status = 'RUNNING' AND lease_expire_at > clock_timestamp()
   ```
   Kafka replies are matched by `(task_id, attempt_id, current_step, wait_id)` under `FOR UPDATE` in `Resume`. Any late worker or stale reply gets `RowsAffected() == 0` and increments `evohelix_scheduler_fencing_rejected_total`.
3. **Transactional Outbox (`WAITING_LLM`):** `Wait` persists `wait_request`, `wait_id`, `wait_deadline`, and `published = false` inside the same PostgreSQL update that releases worker ownership. The `scheduler` leader polls the partial index `idx_eval_tasks_unpublished` every `200 ms`, produces up to 100 requests in parallel to Kafka, and sets `published = true`.
4. **Two-layer liveness leases:**
   - **Fast node layer (etcd 6s lease):** Each worker maintains `/workers/<worker_id>` with a 6s lease renewed every 2s. `scheduler` watches `/workers/` `DELETE` events to immediately reclaim tasks from `kill -9`'d workers in ~4–5s. Workers also watch their own key and immediately cancel in-flight contexts on lease loss.
   - **Step safety layer (PG 30s lease):** Every step holds a 30s `lease_expire_at` renewed at each `Advance`. If a worker hangs while its heartbeat still fires, `RecoverExpired` reclaims the task at ~30s.
5. **Graceful `SIGTERM` drain:** On signal, workers stop claiming new tasks and reading Kafka replies, wait up to `20 s` for active steps to reach a checkpoint, then call `Store.Release` and revoke their etcd lease (`4 s` budget).

## Alternatives Considered

- **Workflow engine dependency (Temporal / Cadence):** Powerful, but adds a heavy external server cluster and operational surface when PostgreSQL + etcd + Kafka are already required by the platform.
- **Static partition sharding across workers:** Rejected due to poor bimodal load balancing (verified in `M5`: dynamic stealing cut skew from `3.211` to `2.218`).
- **Single short PG lease (e.g., 5s) without etcd node lease:** Rejected because legitimate sandbox or tool calls regularly exceed 5s, requiring high-frequency DB heartbeat writes per task.

## Consequences & Trade-offs

- **Positive:** Exactly-once logical result semantics (`PRIMARY KEY (job_id, case_id)` + Fencing Token CAS); sub-6s leader and worker crash recovery; zero lost tasks across Kafka/worker/scheduler faults; zero extra workflow orchestrator infrastructure.
- **Trade-off:** PostgreSQL becomes the central write authority for step transitions; at very high task churn (tens of thousands of step transitions/sec), `eval_tasks` requires tuning `autovacuum` and connection pooling (e.g., PgBouncer) or horizontal sharding by `job_id`.

## Verification

Audited in `M5` (`bench/results/REPORT.md`):

- **Scheduler `kill -9` leader failover:** `5.140 s` handover to `scheduler-peer` (`<= 10s` PASS).
- **Worker `kill -9` reclaim:** `4.499 s` to new `attempt_id` claim (`2/2` unique results, `<= 10s` PASS).
- **Stuck step (35s) + fencing:** Reclaimed at `30.734 s`; healthy sibling completed in `+0.80 s`; zombie commit rejected (`RowsAffected=0`, `fencing_rejected{op="advance"}=1`).
- **Transactional Outbox crash gap:** `4/4` durable unpublished `WAITING_LLM` rows recovered cleanly after Kafka resumed.
- **`SIGTERM` graceful drain:** `20/20` tasks completed with `0` execution errors.
