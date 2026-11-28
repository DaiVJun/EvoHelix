# Quickstart Guide

This tutorial brings up the full **EvoHelix** local stack with Docker Compose and walks you through a complete end-to-end AgentOps lifecycle:

1. Start all middleware and EvoHelix services.
2. Send an online SSE Agent request and verify trace ingestion in ClickHouse.
3. Record external tool calls and seal an immutable recording set.
4. Register an immutable dataset & candidate config, then run a deterministic replay evaluation job.
5. Submit a paired offline-gated canary release and inspect live dashboards.

> **Time required:** ~5 minutes (excluding initial Docker image downloads/builds).

---

## Prerequisites

- **Docker Engine** & **Docker Compose v2** (`docker compose version`)
- `curl` (or `Invoke-RestMethod` on PowerShell)
- **Go 1.23+** *(optional, only for running `go test ./...` locally)*

---

## Step 1: Start the Local Stack

Clone the repository and launch the middleware stack (`deploy/docker-compose.yml`) together with the EvoHelix services (`deploy/apps.yml`).

### Linux / macOS

```bash
git clone https://github.com/Tsubaki-01/EvoHelix.git
cd EvoHelix

docker compose -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml up -d --build
```

Default host ports: `gateway=8080`, `scheduler=8081`, `demo-tools=8083`, `replay-proxy=8084`, `model-consumer=8087`, `canary-controller=8088`, `gateway-b=8089`, `mock-llm=18080`.

### Windows (WSL2 / Docker Desktop)

Windows Hyper-V / WinNAT commonly reserves TCP ports inside `8080–8089`. Add `-f bench/compose.bench-ports.yml` to remap host ports to `28080–28089` while keeping internal container ports unchanged inside `evohelix_default`:

```powershell
docker compose -p evohelix `
  -f deploy/docker-compose.yml `
  -f deploy/apps.yml `
  -f bench/compose.bench-ports.yml up -d --build
```

Verify that all core services are running and init jobs exited cleanly:

```bash
docker compose -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml ps
```

In the commands below, set shell variables matching your port layout:

```bash
# Linux / macOS
export GW=http://localhost:8080
export SCHED=http://localhost:8081
export TOOLS=http://localhost:8083
export PROXY=http://localhost:8084
export CANARY=http://localhost:8088

# Windows (with bench/compose.bench-ports.yml): use 28080, 28081, 28083, 28084, 28088
```

---

## Step 2: Send an Online SSE Request & Record Tool Calls

Send an SSE request to `gateway` with `X-Replay-Mode: record` and a recording set name (`demo-set-1`). The gateway:

- Routes the session using `crc32(session_id) % 100` against the active etcd route (`stable` by default).
- Calls `replay-proxy` in `record` mode, which forwards to `demo-tools` and persists a draft entry in MinIO.
- Streams SSE chunks from `mock-llm` back to the client while capturing the trace asynchronously into Kafka (`prod.traces`) → `trace-ingester` → ClickHouse.

```bash
curl -N -i -X POST "$GW/v1/agent" \
  -H "Content-Type: application/json" \
  -H "X-Replay-Mode: record" \
  -H "X-Recording-Set: demo-set-1" \
  -H "X-Case-ID: case-order-42" \
  -d '{
    "session_id": "sess-quickstart-1",
    "input": "Summarize order #42",
    "stream": true,
    "tools": [
      {"name": "read", "args": {"id": "order-42"}},
      {"name": "write", "args": {"id": "order-42"}}
    ]
  }'
```

Inspect the response headers returned by `gateway`:

- `X-Config-Version: stable`
- `X-Cohort: control`
- `X-Stage: 0`
- `X-Route-Revision: <etcd-mod-revision>`

Wait ~1 second and confirm the trace was ingested into ClickHouse:

```bash
curl -s -u evohelix:evohelix-local \
  "http://localhost:8123/?query=SELECT+trace_id,session_id,config_version,status,latency_ms+FROM+traces+ORDER+BY+occurred_at+DESC+LIMIT+5+FORMAT+PrettyCompact"
```

---

## Step 3: Seal the Recording Set

Freeze all draft tool recordings in `demo-set-1` into an immutable per-case manifest in MinIO (coordinated with a PostgreSQL transaction advisory lock):

```bash
curl -i -X POST "$PROXY/recordings/demo-set-1/seal"
# Expected: HTTP/1.1 204 No Content
```

Check `demo-tools` live call counters before running replay:

```bash
curl -s "$TOOLS/counts"
# Expected: {"read":1,"write":1}
```

---

## Step 4: Register a Dataset & Candidate Config, Then Run Evaluation

1. **Create an immutable candidate config (`v2`) in etcd via `scheduler`:**

```bash
curl -s -X PUT "$SCHED/configs/v2" \
  -H "Content-Type: application/json" \
  -d '{
    "system": "Answer concisely using verified tool output.",
    "model": "gpt4o"
  }'
```

2. **Upload an immutable evaluation dataset (`ds-demo-1`) to MinIO via `scheduler`:**

```bash
curl -s -X PUT "$SCHED/datasets/ds-demo-1" \
  -H "Content-Type: application/json" \
  -d '{
    "cases": [
      {
        "case_id": "case-order-42",
        "source_trace_id": "quickstart-trace-1",
        "input": "Summarize order #42",
        "recording_set_id": "demo-set-1",
        "tools": [
          {"name": "read", "args": {"id": "order-42"}},
          {"name": "write", "args": {"id": "order-42"}}
        ],
        "oracle": {
          "pattern": "Summarize order #42"
        }
      }
    ]
  }'
```

3. **Submit an evaluation job against `v2`:**

```bash
curl -s -X POST "$SCHED/jobs" \
  -H "Content-Type: application/json" \
  -d '{"dataset_version": "ds-demo-1", "config_version": "v2"}'
# Returns: {"job_id":"<JOB_ID>"}
```

4. **Poll job status & results:**

```bash
curl -s "$SCHED/jobs/<JOB_ID>"
```

Within a couple of seconds, `status` transitions `PENDING → RUNNING → COMPLETED`, and the `results[0].sources` map shows `{"L1": 2}` (both tool calls served deterministically from the sealed recording). Re-check `$TOOLS/counts`:

```bash
curl -s "$TOOLS/counts"
# Still {"read":1,"write":1} — zero live backend calls during replay!
```

---

## Step 5: Submit a Paired Offline-Gated Canary Release

Submit a release comparing `parent_version: "stable"` against `config_version: "v2"` on `ds-demo-1`. `canary-controller` atomically schedules both baseline and candidate evaluation jobs, evaluates the 4-metric offline gate, and transitions passing candidates into stepped `5% → 25% → 50% → 100%` canary rollout:

```bash
curl -s -X POST "$CANARY/releases" \
  -H "Content-Type: application/json" \
  -d '{
    "dataset_version": "ds-demo-1",
    "parent_version": "stable",
    "config_version": "v2",
    "primary_metric": "pass_rate",
    "options": {
      "observe_seconds": 30,
      "min_samples": 100,
      "error_tolerance": 0.01,
      "latency_tolerance": 0.10,
      "consecutive": 2
    }
  }'
# Returns: {"release_id":"<RELEASE_ID>"}
```

Inspect the release gate evaluation and rollout history:

```bash
curl -s "$CANARY/releases/<RELEASE_ID>"
```

---

## Step 6: Inspect Observability Dashboards

- **Grafana:** Open `http://localhost:3000` (`admin` / `admin`) → Dashboards → **EvoHelix** (15 pre-provisioned panels covering collector buffer/WAL, Kafka consumer lag, per-model RPM/TPM & 429s, canary error rate/P99/ratio, gateway TTFT, replay proxy tier rate/P99, scheduler fencing/lease reclaims, and sandbox states).
- **Prometheus:** Open `http://localhost:9090/targets` to verify all scrape targets (`mock-llm`, `gateways`, `inference`, `canary`, `kafka`, `scheduler`, `replay-proxy`).
- **MinIO Console:** Open `http://localhost:9001` (`evohelix` / `evohelix-local`) to browse the `evohelix` bucket (`datasets/`, `recordings/`, `recording-objects/`, `bodies/`).

---

## Stopping & Cleaning Up

```bash
# Stop containers while preserving volumes
docker compose -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml down

# Stop containers and wipe local data volumes for a fresh start
docker compose -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml down -v
```

---

## Next Steps

- Deploy hardened Kubernetes sandboxes & KEDA autoscaling: [Kubernetes & KEDA Installation](./installation.md)
- Connect real OpenAI / vLLM endpoints and custom tool policies: [Configuration & Tuning Guide](../guides/configuration.md)
- Understand how every subsystem works under the hood: [System Architecture Overview](../architecture/overview.md)
- Run the automated `M0–M8` benchmark & chaos suite: [Benchmark & Chaos Verification](../benchmarks/overview.md)
