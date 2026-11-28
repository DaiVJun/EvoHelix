# EvoHelix Repository Cheat-Sheet (for Agents)

Go 1.22+ monorepo implementing a distributed AgentOps evaluation, deterministic record-replay, async pull inference bus, K8s sandbox pool, and dual-path canary rollback platform.

## Module Map & Entrypoints
- `cmd/gateway` + `internal/gateway`, `internal/collector`, `internal/configcenter`: Online SSE gateway (`:8080`), dual lock-free Vyukov MPMC ring buffers (`internal/collector/ring.go`), 256 MiB byte budget (`COLLECTOR_BUDGET_BYTES`), `sync.Pool`, framed WAL (`internal/collector/wal.go`), etcd session-sticky routing (`crc32 % 100`).
- `cmd/replay-proxy` + `internal/proxy`: L1 exact / L2 business-key + Jaccard / L3 read-write split proxy (`:8084`), PG advisory lock (`pg_advisory_xact_lock`) for Record/Seal consistency, Redis + MinIO cache.
- `cmd/scheduler`, `cmd/worker` + `internal/scheduler`, `internal/engine`: etcd leader election, PG step state machine (`FOR UPDATE SKIP LOCKED`), `attempt_id` Fencing Token CAS, Transactional Outbox (`WAITING_LLM`), two-layer leases (etcd 6s node / PG 30s task), graceful `SIGTERM` drain.
- `cmd/model-consumer` + `internal/inference`, `internal/model`: Per-model isolated Kafka topics, Redis Lua continuous RPM/TPM dual token buckets (`quota.go`), 9:1 guaranteed-floor fair slot scheduler (`fair_scheduler.go`) + 100% idle borrowing.
- `internal/sandbox` + `deploy/k8s/`: K8s `SharedInformer` One-shot Warm Pod Pool (`resourceVersion` CAS), NetworkPolicy/LimitRange/SecurityContext hardening, KEDA PG+Kafka dual-trigger scale-to-zero.
- `cmd/canary-controller` + `internal/release`, `internal/evolution`: Paired 4-metric offline gate (`pass_rate`, `tool_error_rate`, `avg_agent_tokens < +10%`, `p99_latency_ms`), stepped canary (`5→25→50→100%`), fast-path (3×1s buckets, ≥50/s, >20% err, ≤5s E2E) & slow-path (30s Prom window, ≤3s convergence).
- `cmd/mock-llm`, `cmd/demo-tools`, `cmd/trace-ingester`: Controllable OpenAI-compatible mock (`FirstDelay + 2*ChunkDelay` for 3-chunk SSE), countable tool backend (`delay_ms`/`fail`/`size`, `GET /counts`), Kafka→ClickHouse batch ingester.

## Local Runtime & Ports (Already Verified — Do Not Re-Probe)
- **Compose stack**: `docker compose -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml -f bench/compose.bench-ports.yml ...`
- **Windows reserved port workaround**: `bench/compose.bench-ports.yml` overrides host ports to unreserved `28080-28089` while keeping internal container ports unchanged inside `evohelix_default`:
  - `gateway` `28080->8080`, `scheduler` `28081->8081`, `demo-tools` `28083->8083`, `replay-proxy` `28084->8084`, `model-consumer` `28087->8087`, `canary-controller` `28088->8088`, `gateway-b` `28089->8080`, `mock-llm` `18080->8080`.
  - Middleware: Postgres `15432` (`evohelix/evohelix/evohelix`), ClickHouse `8123` (`evohelix/evohelix-local`), Kafka `19092`, Redis `6379`, etcd `2379`, MinIO `9000` (`evohelix/evohelix-local`, bucket `evohelix`), Prometheus `9090` (1s scrape), Grafana `3000` (`admin/admin`).
- **Cached offline images**: `alpine:3.22`, `rancher/k3s:v1.32.4-k3s1`, `ghcr.io/k3d-io/k3d-tools:5.8.3`, and all `evohelix/*:local` images.

## Key Commands & Guardrails
- **Go unit/microbench**: `go test ./...` and `go test "-run=^$" "-bench=." -benchmem ./internal/collector ./internal/inference ./internal/proxy`
- **Benchmark harness**: `python bench/run.py --suite <m0|m1|m2|m3|m4|m5|m6|m7|m8|all>` (`bench/loadgen` cross-compiles to `bench/.bin/loadgen-linux` and runs inside `alpine:3.22` on `--network evohelix_default`).
- **Hard constraints**: Keep `go.mod`/`go.sum` untouched unless approved; never weaken benchmark assertions or fabricate numbers; never create or edit `.md` documentation files from Codex (Antigravity owns all docs).
