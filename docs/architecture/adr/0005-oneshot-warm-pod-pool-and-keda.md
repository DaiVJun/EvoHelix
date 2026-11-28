# ADR-0005: One-Shot Kubernetes Warm Pod Pool & Dual-Trigger KEDA Autoscaling

- **Status:** Accepted
- **Date:** 2026-11-28
- **Components:** `internal/sandbox`, `deploy/k8s/`

## Context

Evaluating code-generating agents requires executing untrusted LLM-produced code and test assertions. Running that code directly inside evaluation workers risks host compromise, lateral access to PostgreSQL/etcd/MinIO, and noisy OOM crashes. Conversely, spinning up a fresh Kubernetes Pod on demand for every evaluation case incurs multi-second cold-start latency, while keeping static evaluation workers permanently running wastes cluster compute between regression runs.

## Decision

We combine a **hardened one-shot Kubernetes Warm Pod Pool** with **dual-trigger KEDA scale-to-zero** (`internal/sandbox`, `deploy/k8s/`):

1. **Namespace & defense-in-depth hardening (`deploy/k8s/sandbox-policy.yaml`, `internal/sandbox/pool.go`):**
   - Dedicated namespace `evohelix-sandboxes` with deny-all egress `NetworkPolicy` (`egress: []`) and `LimitRange` (`50m/32Mi` request, `500m/128Mi` limit).
   - Every sandbox pod enforces `AutomountServiceAccountToken: false`, `RunAsNonRoot: true`, `RunAsUser/Group: 1000`, `SeccompProfile: RuntimeDefault`, `ReadOnlyRootFilesystem: true`, `AllowPrivilegeEscalation: false`, `Capabilities.Drop: ["ALL"]`, and a `64 MiB` `/tmp` `emptyDir`.
2. **One-shot Warm Pod Pool with `SharedInformer` + `resourceVersion` CAS:**
   - The `scheduler` leader reconciles `SANDBOX_CAPACITY` ready pods every `500 ms` and reaps terminated or TTL-expired (`evohelix.io/lease-until`) orphan pods.
   - Workers watch `app=evohelix-sandbox` pods via a local `SharedInformer` cache (avoiding API-server list storms) and claim an idle `PodReady` pod atomically by annotating `evohelix.io/task` + `evohelix.io/lease-until` via Kubernetes `Update` (`resourceVersion` optimistic concurrency). `409 Conflict` retries transparently on the next warm pod.
   - Code runs via `pods/exec` (WebSocket executor with automatic SPDY fallback) piping JSON stdin into `python /opt/evohelix/run.py`. Immediately on exit, the worker deletes the pod (`GracePeriodSeconds: 0` with UID precondition)—pods are **never reused** across tasks.
3. **Dual-trigger KEDA `ScaledObject` (`deploy/k8s/scaler.yaml`):**
   - Scales `eval-worker` `0 → 8 → 0` (`pollingInterval: 5s`, `cooldownPeriod: 30s`) based on **both**:
     1. PostgreSQL query: `SELECT count(*) FROM eval_tasks WHERE status IN ('PENDING','RUNNING')` (`targetQueryValue: 4`, `activationTargetQueryValue: 0`).
     2. Kafka consumer lag on `llm.reply.events` restricted to `partitionLimitation: "2,3"` (eval replies only, `lagThreshold: 4`, `activationLagThreshold: 0`).

## Alternatives Considered

- **Reusable long-lived sandbox pods (resetting `/tmp` between runs):** Rejected because lingering background processes, filesystem residue, or memory leaks break determinism and create cross-case contamination risks.
- **Cold pod per case (`SANDBOX_MODE=cold`):** Retained as an explicit configuration mode for baseline comparisons, but rejected as default because P50 acquire latency is `4.37×` slower (`1,967.7 ms` vs `450.0 ms`).
- **Single-trigger KEDA (PostgreSQL only):** Rejected because once all tasks enter `WAITING_LLM`, the PostgreSQL `PENDING`/`RUNNING` count drops to `0`—scaling workers to zero before LLM replies return would deadlock reply consumption without the Kafka `llm.reply.events` partitions `2,3` trigger.

## Consequences & Trade-offs

- **Positive:** Eliminates cross-task contamination via destroy-on-exit; prevents lateral network access and memory exhaustion; cuts P50 sandbox acquisition `4.37×`; scales evaluation workers cleanly to zero when idle without deadlocking `WAITING_LLM` tasks.
- **Trade-off:** Maintaining `SANDBOX_CAPACITY` warm pods consumes a small baseline footprint (`4 × 32 MiB` requests = `128 MiB` default); standard Linux containers share the host kernel (for hostile multi-tenant workloads, pair the namespace with gVisor/Kata `RuntimeClass`).

## Verification

Audited in `M6` on local K3s `v1.32.4-k3s1` + KEDA `v2.16.1` (`bench/results/REPORT.md`):

- **Warm vs. Cold Pool (40 cases each):** `acquire_ms` P50 **`1,967.7 → 450.0 ms` (`4.37×`)**, uncontested warm hit mean **`118.8 ms`**, P99 `4,888.9 → 2,457.1 ms` (`1.99×`); `7` concurrent CAS conflicts resolved with `40/40` PASS.
- **Security & Isolation:** Verified `UID=1000`, read-only rootfs, egress blocked to `postgres:5432` ClusterIP (control pod succeeded), cgroup `128 MiB / 0.5 CPU`, 256 MiB allocation OOM-killed (`exit 137`), orphan Pod TTL-deleted in **`0.672 s`** (`0` lingering).
- **KEDA `0→N→0`:** PostgreSQL trigger woke in `4.906 s` (full cycle `34.641 s`, `8/8` PASS); Kafka trigger woke in `3.125 s` (full cycle `33.421 s`, `8/8` PASS).
