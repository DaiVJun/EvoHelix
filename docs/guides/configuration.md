# Configuration & Tuning Guide

All EvoHelix services are configured explicitly through environment variables (parsed in `internal/platform` and `internal/storage`) plus optional JSON policy/model files. There are no hidden config files—every default below is verified directly against the Go entrypoints.

---

## 1. Common Infrastructure & Logging Variables

Shared across all services that connect to infrastructure backends:

| Variable | Default | Used By | Description |
| :--- | :--- | :--- | :--- |
| `LOG_LEVEL` | `INFO` | All services | Structured JSON `slog` level on stderr (`DEBUG`, `INFO`, `WARN`/`WARNING`, `ERROR`) |
| `PG_URL` | `postgres://evohelix:evohelix@localhost:15432/evohelix?sslmode=disable` | `replay-proxy`, `scheduler`, `worker`, `canary-controller` | PostgreSQL connection string (`pgxpool`) |
| `REDIS_ADDR` | `localhost:6379` | `gateway`, `replay-proxy`, `scheduler`, `worker`, `model-consumer` | Redis `host:port` for replay cache, Lua quotas, and Pub/Sub wakeup |
| `ETCD_ENDPOINTS` | `localhost:2379` | `gateway`, `scheduler`, `worker`, `canary-controller` | Comma-separated etcd client endpoints |
| `KAFKA_BROKERS` | `localhost:19092` | `gateway`, `scheduler`, `worker`, `model-consumer`, `trace-ingester` | Comma-separated Kafka seed brokers |
| `MINIO_ADDR` | `localhost:9000` | `gateway`, `replay-proxy`, `scheduler`, `worker`, `canary-controller` | MinIO / S3-compatible endpoint (`host:port`) |
| `MINIO_USER` | `evohelix` | Same as above | MinIO static access key |
| `MINIO_PASSWORD` | `evohelix-local` | Same as above | MinIO static secret key |
| `MINIO_BUCKET` | `evohelix` | Same as above | Bucket name for `bodies/`, `datasets/`, `recordings/`, `evolution/` |
| `CK_URL` | `http://localhost:8123` | `trace-ingester`, `canary-controller` | ClickHouse HTTP interface URL |
| `CK_USER` | `evohelix` | `trace-ingester`, `canary-controller` | ClickHouse HTTP basic-auth user |
| `CK_PASSWORD` | `evohelix-local` | `trace-ingester`, `canary-controller` | ClickHouse HTTP basic-auth password |

---

## 2. Service-Specific Environment Variables

### `cmd/gateway`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | `:8080` | HTTP listen address (`/v1/agent`, `/v1/feedback`, `/metrics`) |
| `MODEL_BASE_URL` | `http://localhost:18080/v1` | Default OpenAI-compatible base URL for direct upstream calls |
| `TOOL_BASE_URL` | `http://localhost:8083` | Direct tool backend URL (when `X-Replay-Mode` header is absent) |
| `REPLAY_PROXY_URL` | `http://localhost:8084` | Replay proxy URL (used whenever `X-Replay-Mode` header is present) |
| `TOOL_POLICIES_FILE` | `""` *(built-in defaults)* | Path to JSON array of `ToolPolicy` objects for client sequence keys |
| `COLLECTOR_MODE` | `optimized` | `optimized` enables dual Vyukov ring + WAL collector; `off` disables trace capture (used for A/B baseline overhead benchmarks) |
| `COLLECTOR_BUDGET_BYTES` | `268435456` (`256 MiB`) | Positive `int64` hard byte ceiling for in-memory trace capture; top `10%` is reserved for high-priority anomalies |
| `WAL_DIR` | `var/gateway-wal` | Local directory for crash-safe framed binary WAL segments (`512 MiB` max, `128 MiB` high-priority reserve) |
| `SLOW_THRESHOLD` | `1s` | Go duration above which requests are classified as high-priority anomalies (`100%` tail-sampled) |
| `QUEUE_TRANSPORT_ENABLED` | `true` | Enable Kafka + Redis Pub/Sub online inference bus (`?transport=queue`) |
| `ROUTING_ENABLED` | `false` (`"1"` in Compose) | Enable etcd Watch canary routing and 1-second fast-path reporting to `canary-controller` |
| `STABLE_SNAPSHOT` | `var/stable.json` | Local fallback snapshot file written atomically whenever the `stable` version changes |
| `CONTROLLER_URL` | `http://localhost:8088` | `canary-controller` URL for `POST /gateway-seconds` reports |
| `GATEWAY_ID` | `gateway` | Unique gateway instance identifier included in fast-path reports (must match `GATEWAY_INSTANCES`) |
| `PPROF_ADDR` | `""` *(disabled)* | Optional separate bind address (e.g., `:6060`) serving `net/http/pprof` |

### `cmd/replay-proxy`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | `:8084` | HTTP listen address (`/tools/{name}`, `/recordings/{set}/seal`, `/metrics`) |
| `TOOLS_URL` | `http://localhost:8083` | Live downstream tool backend base URL (used in `record` mode and `L3_live_read` fallback) |
| `TOOL_POLICIES_FILE` | `""` *(built-in defaults)* | Path to JSON tool policies file (see Section 4 below) |

### `cmd/scheduler`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | `:8081` | HTTP listen address (`/datasets/{version}`, `/configs/{version}`, `/jobs`, `/jobs/{id}`, `/metrics`) |
| `SANDBOX_ENABLED` | `false` | Enable Kubernetes `SharedInformer` Warm Pod Pool reconciler under scheduler leader |
| `SANDBOX_NAMESPACE` | `evohelix-sandboxes` | Target namespace for isolated sandbox pods |
| `SANDBOX_IMAGE` | `evohelix/sandbox:local` | Container image for sandbox pods |
| `SANDBOX_MODE` | `warm` | `warm` (pre-warmed one-shot pool) or `cold` (create-on-demand per step) |
| `SANDBOX_CAPACITY` | `4` | Desired ready + starting warm sandbox pod count (`>= 0`) |

### `cmd/worker`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `WORKER_SLOTS` | `4` | Maximum concurrent task steps executed by this worker replica |
| `MODEL_STEP_TIMEOUT` | `2m` | Deadline window for an individual `WAITING_LLM` step before lease/deadline expiry |
| `REPLAY_PROXY_URL` | `http://localhost:8084` | Replay proxy endpoint for tool replay steps |
| `TOOL_POLICIES_FILE` | `""` | Path to JSON tool policies file for deterministic occurrence sequencing |
| `SANDBOX_ENABLED` | `false` | Enable executing `code` assertions via the Kubernetes sandbox pool |
| `SANDBOX_NAMESPACE` / `SANDBOX_IMAGE` / `SANDBOX_MODE` / `SANDBOX_CAPACITY` | Same as `scheduler` | Sandbox pool client settings (worker uses `SharedInformer` to claim warm pods) |
| `WORKER_METRICS_ADDR` | `""` *(disabled)* | Optional Prometheus `/metrics` listen address (e.g., `:8082`) |

### `cmd/model-consumer`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `MODEL_CONSUMER_ADDR` | `:8087` | Prometheus `/metrics` HTTP listen address |
| `MODEL_TOTAL_SLOTS` | `100` | Maximum concurrent in-flight upstream HTTP calls per model pool |
| `MODEL_ONLINE_MAX_SLOTS` | `90` | Upper concurrency cap for `online` lane; `MODEL_TOTAL_SLOTS - MODEL_ONLINE_MAX_SLOTS` (`10`) is guaranteed floor for `eval` |
| `MODELS_CONFIG` | `""` *(built-in local models)* | JSON array of `model.Spec` entries (see Section 3 below) |

### `cmd/canary-controller`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | `:8088` | HTTP listen address (`/releases`, `/releases/{id}`, `/releases/{id}/promote`, `/gateway-seconds`, `/evolution/generate`, `/evolution/leads`, `/metrics`) |
| `GATEWAY_INSTANCES` | `gateway` | Comma-separated expected gateway instance IDs participating in route convergence and fast-path quorum (Compose sets `gateway,gateway-b`) |
| `PROMETHEUS_URL` | `http://localhost:9090` | Prometheus HTTP API base URL queried by the 30s slow-path detector |
| `MODEL_BASE_URL` | `http://localhost:18080/v1` | OpenAI-compatible base URL used by `LLMPromptDiffStrategy` (`llm_diff`) |
| `TOOL_POLICIES_FILE` | `""` | Path to JSON tool policies file for badcase tool-call sequencing |
| `SLOW_THRESHOLD` | `1s` | Slow-request threshold (in ms) used when scanning ClickHouse traces for latency badcases |
| `EVOLUTION_INTERVAL` | `5m` | Periodic badcase scan interval under `/evohelix/canary/leader` (must be `>= 1s`) |
| `EVOLUTION_PLAN` | `""` *(leads-only mode)* | Optional path to a JSON `evolution.Plan` file executed periodically; when empty, scans leads into MinIO `evolution/leads/latest.json` |

### `cmd/mock-llm` & `cmd/demo-tools`

| Variable | Default | Service | Description |
| :--- | :--- | :--- | :--- |
| `MOCK_ADDR` | `:8080` | `mock-llm` | HTTP listen address (`/v1/chat/completions`, `/metrics`) |
| `MOCK_LOG_MESSAGES` | `false` | `mock-llm` | Log full request message arrays for debugging |
| `MOCK_GPT4O_RPM` / `MOCK_GPT4O_TPM` | `6000` / `600000` | `mock-llm` & `model.LoadRegistryFromEnv()` | Per-minute RPM/TPM quotas for `gpt4o` (shared via `deploy/model-quotas.env`) |
| `MOCK_VLLM_QWEN_RPM` / `MOCK_VLLM_QWEN_TPM` | `6000` / `600000` | Same as above | Per-minute RPM/TPM quotas for `vllm-qwen` |
| `MOCK_<MODEL>_FIRST_DELAY` | `20ms` | Same as above | Simulated TTFT before first SSE chunk (`0s` for hot-path ceiling tests) |
| `MOCK_<MODEL>_CHUNK_DELAY` | `10ms` | Same as above | Delay between subsequent chunks (total mock latency = `FirstDelay + 2 * ChunkDelay` for 3-chunk responses) |
| `LISTEN_ADDR` | `:8083` | `demo-tools` | HTTP listen address (`/tools/{read\|write\|poll}`, `/counts`) |

---

## 3. Configuring Real LLM Providers (`MODELS_CONFIG`)

By default, `model.LoadRegistryFromEnv()` registers two local mock models (`gpt4o` and `vllm-qwen`). To route `model-consumer`, `gateway`, `scheduler`, and `worker` to real OpenAI-compatible providers (OpenAI, vLLM, SGLang, LiteLLM), set `MODELS_CONFIG` to a JSON array of `model.Spec` objects across those services:

```json
[
  {
    "id": "gpt4o",
    "provider": "openai",
    "base_url": "https://api.openai.com/v1",
    "api_key": "sk-...",
    "rpm": 500,
    "tpm": 300000
  },
  {
    "id": "vllm-qwen",
    "provider": "vllm",
    "base_url": "http://vllm-qwen.internal:8000/v1",
    "api_key": "",
    "rpm": 3000,
    "tpm": 1500000
  }
]
```

> **Important:** Make sure Kafka topic `llm.req.eval.<id>` exists for every registered model ID (by default `kafka-init` creates `llm.req.eval.gpt4o` and `llm.req.eval.vllm-qwen` with 4 partitions each because `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`).

---

## 4. Configuring Tool Replay Policies (`TOOL_POLICIES_FILE`)

Point `TOOL_POLICIES_FILE` on `replay-proxy`, `gateway`, `worker`, and `canary-controller` to a JSON array of `ToolPolicy` definitions:

```json
[
  {
    "name": "get_order",
    "read_only": true,
    "volatile_fields": ["nonce", "timestamp", "trace_id", "request_id"],
    "business_keys": ["order_id", "tenant_id"],
    "l2_min_similarity": 0.6
  },
  {
    "name": "refund_order",
    "read_only": false,
    "volatile_fields": ["nonce", "timestamp", "trace_id", "request_id"],
    "safe_mock": {
      "status": 200,
      "body": {"status": "mocked_refund_ok"},
      "source": "mock_write"
    }
  }
]
```

**Field semantics (`internal/proxy/policy.go`):**

- `read_only`: Controls L2/L3 behavior. When `false`, L2 fuzzy matching is skipped and any L1 miss returns `safe_mock` (`L3_write_mock`)—never hitting the live downstream tool.
- `volatile_fields`: Recursively stripped from JSON objects before computing L1 exact SHA-256 hashes. Defaults to `["nonce", "timestamp", "trace_id", "request_id"]`.
- `business_keys`: Subset of top-level normalized fields hashed for L2 structured business-key matching (`L2_biz`). Ambiguous parameter families sharing the same business key are rejected and fall through cleanly.
- `l2_min_similarity`: Minimum Jaccard token similarity threshold in `(0, 1]` for L2 fallback (`L2_sim`, default `0.6`, built-in `read`/`poll` default `0.5`).
- `safe_mock`: Static HTTP response returned for unrecorded write calls in replay mode.

---

## 5. Production Tuning Recommendations

| Dimension | Knob(s) | Guidance |
| :--- | :--- | :--- |
| **Gateway Memory Ceiling** | `COLLECTOR_BUDGET_BYTES` | Default `256 MiB` safely handles 1,000+ concurrent 5s SSE streams (measured peak `176.27 MiB`). Adaptive tail sampling begins shedding normal traffic at `60%` fill and reserves the top `10%` strictly for high-priority anomalies. |
| **Collector Disk Spillover** | `WAL_DIR` | Mount on fast local SSD / `emptyDir`. Capacity is bounded at `512 MiB` with `128 MiB` reserved for high-priority records; high-priority appends evict queued normal segments when full. |
| **Online vs Eval Fairness** | `MODEL_TOTAL_SLOTS`, `MODEL_ONLINE_MAX_SLOTS` | Default `100` / `90` enforces `9:1` weighted turns under contention with a `10`-slot eval floor and `100%` idle borrowing. Size `MODEL_TOTAL_SLOTS` to match upstream concurrency limits per model replica. |
| **Worker Concurrency & Drain** | `WORKER_SLOTS`, `stop_grace_period` / `terminationGracePeriodSeconds` | Worker drains in-flight steps for up to `20s` on `SIGTERM` before releasing remaining PG leases (`4s` cleanup). Set container grace period `>= 35s` (Compose uses `40s`, K8s uses `35s`). |
| **Canary Safety Thresholds** | Release `options` JSON (`observe_seconds`, `min_samples`, `error_tolerance`, `latency_tolerance`, `consecutive`, `manual_at`) | Defaults: `60s` observation, `200` candidate samples, `1%` error tolerance, `10%` P99 tolerance, `2` consecutive 30s slow-window hits. Set `manual_at: 25` to require an explicit `POST /releases/{id}/promote` before scaling past `5%`. |
| **Windows Local Port Safety** | `bench/compose.bench-ports.yml` | Always append `-f bench/compose.bench-ports.yml` on Windows hosts to bypass WinNAT port exclusions on `8080–8089`. |
