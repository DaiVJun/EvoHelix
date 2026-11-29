# EvoHelix Benchmark & Chaos Verification Report (`M0 – M8`)

> Generated from full-scale (`full_scale: true`, non-`--quick`) runs of `python bench/run.py --suite <m0..m8>`. Every figure below is directly audited from `meta.json`, `raw.json`, `report.json`, and `pprof/*.top.txt` under `bench/results/`. Raw per-run artifact directories (`bench/results/m*/`, ~278 MB total) are excluded from Git via `.gitignore`; reproduce any suite locally using Section 5.

---

## 1. Testbed & Environment Calibration

| Parameter | Verified Value (`meta.json`) |
| :--- | :--- |
| **Host OS & CPU** | Windows `10.0.26200` · Intel Core i7-13650HX (14 cores / 20 logical threads) · 31.71 GiB RAM |
| **Go Toolchain** | `go1.27.4 windows/amd64` (load generator cross-compiled with `CGO_ENABLED=0 GOOS=linux GOARCH=amd64`) |
| **Docker Engine** | `29.8.2` (WSL2 Linux backend: 20 CPUs, 9.71 GiB RAM) · bridge network `evohelix_default` |
| **Linux Container Limits** | `ulimit -n = 65536` · `ip_local_port_range = 32768 60999` (28,232 ephemeral ports) |
| **Compose Stack** | `deploy/docker-compose.yml` + `deploy/apps.yml` + `deploy/compose.windows.yml` (host ports `28080–28089`, internal container ports unchanged) |
| **Kubernetes / KEDA (M6)** | Local single-node K3s `v1.32.4-k3s1` + KEDA `v2.16.1` (`keda-operator`, `keda-metrics-apiserver`, `keda-admission` Running) |
| **Observability Stack** | Prometheus `v3.2.1` (1s scrape, 5 core jobs / 6 targets `up=1`) + Grafana `v11.5.2` (`EvoHelix` 15-panel dashboard) |
| **Base Git SHA** | `9f06e569` + Step 1 Prometheus instrumentation + 4 benchmark-driven production fixes (`go test ./...` PASS) |

---

## 2. Six-Dimension KPI Summary

### 2.1 Business Metrics
| Metric | Measured Result | Baseline / Guardrail | Artifact |
| :--- | :--- | :--- | :--- |
| 2,000-case regression wall time | `4.20 s` median (16-way replay) | `1,048.12 s` serial est. (`249.4×` total) · `65.22 s` 16-way direct (`15.52×` replay net speedup) | `m3-20261128-123132-47aa68/report.json` |
| Canary blast radius & stickiness | `5%` first stage · `100%` session stickiness | `25%` manual gate & `<200` sample hold `100%` enforced | `m7-20261128-141940-8ca1fd/report.json` |
| Rollback MTTR (fatal / mild / P99) | `3.735 s` E2E / `0.438 s` conv / `0.380 s` conv | `0%` false trips on 2s 30% spike | `m7-20261128-141940-8ca1fd/report.json` |
| Token ROI gate accuracy | `11/11` checks PASS (`+9.9%` pass, `+10.0%` reject) | Agent (`18`) & Judge (`42`) tokens strictly separated | `m7-20261128-141940-8ca1fd/report.json` |
| High-priority badcase capture | `1029 / 1029 (100.00%)` under 256 & 32 MiB | `0` `queues_full` drops; 128 KiB payload offloaded to MinIO | `m2-20261128-115746-347601/report.json` |

### 2.2 High-Concurrency & Performance Metrics
| Scenario | Measured Result | Guardrail / Baseline | Artifact |
| :--- | :--- | :--- | :--- |
| **M1** Hot-path ceiling (Mock 0ms) | `17,030.6 QPS` closed-loop (`c=256`, 511,082 reqs, 0 err) · `8,515 QPS` clean open-loop probe | Pre-fix transport leak: `745 QPS` (100% 502) → **`22.9×` recovery** | `m1-20261128-114508-084c30/closed-loop.json` |
| **M1** Paired `AB/BA` `ΔP99` | `1,235 QPS`: median `+0.330 ms` (all 4 `< 0.45 ms`); `3,020 QPS`: `+0.181 ms`; `6,386 QPS`: `+0.948 ms` | `0` HTTP errors; `gc_cpu_fraction` `0.13%–0.64%` | `m1-20261128-120943-22cda0/report.json` |
| **M2** 1,000 active 5s SSE streams | `108,000` streaming reqs (`3×36,000`), **`0` err** · `ΔTTFT P50 = +0.75 ms`, `ΔTTFT P99 = -164.8 ms` | Peak buffer `176.27 MiB / 256 MiB`, `28.86 MiB / 32 MiB (90.20%)`; goroutines `2038→4038→2036` | `m2-20261128-115746-347601/report.json` |
| **M3** Proxy high concurrency | `c=64`: `14,132 QPS` · `c=128`: **`21,305 QPS`** (0 err) · warm server L1 P50 **`0.077 ms`** (`99.95% < 1 ms`) | Sealed cache improved server L1 P50 **`11×`** (`0.840 → 0.077 ms`), L2 P99 `-76%/-81%` | `m3-20261128-132054-d67d01/report.json` |
| **M0** Go microbenchmarks (5-run median) | `FairSlotScheduler`: `5.01–5.24 ns/op`, **`0 B/op`, `0 allocs/op`** · `CollectorOptimized` (16-CPU): `2,901 ns/op` (`-30.6%`), `10,067 B/op` (`-26.1%`) vs Naive · `WAL`: append `97.3–101.5 MB/s`, replay `346.7–390.7 MB/s` | `10/10` PASS across `cpu=1,4,8,16` | `m0-20261128-113826-ad9087/report.json` |

### 2.3 High-Availability & Resilience Metrics
| Fault Drill | Measured Result | Target | Artifact |
| :--- | :--- | :---: | :--- |
| Fatal canary rollback (>20% err) | `3.735 s` E2E (`detection 3.534 s`, `trip→etcd 16.7 ms`, `trip→last_gw 202 ms`) | `≤ 5s` PASS | `m7-20261128-141940-8ca1fd/report.json` |
| Mild (10%) / P99 (+100ms) slow rollback | Post-trip convergence `0.438 s` / `0.380 s` (`detection ~23.88 s`) | `≤ 3s` PASS | `m7-20261128-141940-8ca1fd/report.json` |
| Short spike (2s 30% err) | `0` false rollbacks over 35s quiet window | `0%` PASS | `m7-20261128-141940-8ca1fd/report.json` |
| etcd pause + cold boot + `ErrCompacted` | `100/100` requests available · cold `STABLE_SNAPSHOT` boot PASS · watch rebuilt (`compacted_total 0→1`, rev `295`) · hot reload `0.266 s` | `100%` / `< 1s` PASS | `m7-20261128-141940-8ca1fd/report.json` |
| Kafka 10s pause + oversized 3×512 KiB | `0` gateway errors · WAL peak `1.20 MB` / `0.54 MB` → `46` / `22` replayed to `0 B` (`0` drops) · 3 MinIO refs offloaded | `100%` replay PASS | `m2-20261128-115746-347601/report.json` |
| Worker `SIGTERM` graceful drain | `20 / 20` tasks completed, `0` execution errors | `0` lost PASS | `m5-20261128-140449-b13020/report.json` |

### 2.4 Distributed Systems Metrics
| Mechanism | Measured Result | Target | Artifact |
| :--- | :--- | :---: | :--- |
| Scheduler leader failover (`kill -9`) | `5.140 s` handover to `scheduler-peer` | `≤ 10s` PASS | `m5-20261128-140449-b13020/report.json` |
| Worker `kill -9` reclaim (etcd 6s lease) | `4.499 s` to new `attempt_id` claim (`2/2` unique results) | `≤ 10s` PASS | `m5-20261128-140449-b13020/report.json` |
| Stuck step 35s (PG 30s lease + fencing) | Reclaimed at `30.734 s`; healthy sibling finished at `+0.80 s`; late write fenced (`RowsAffected=0`, `fencing_rejected{op="advance"}=1`) | `[25, 35]s` & `100%` fenced PASS | `m5-20261128-140449-b13020/report.json` |
| Transactional Outbox crash gap | 4 durable unpublished `WAITING_LLM` rows recovered `4/4` after Kafka resume | `0` lost PASS | `m5-20261128-140449-b13020/report.json` |
| Distributed Redis Lua dual buckets | `0 / 83,495` HTTP 429 (`0.000%`) · steady-state RPM utilization `99.98%–99.99%` | `0%` 429 PASS | `m4-20261128-132504-2f211a/report.json` |
| PG Advisory Lock Record vs Seal | `16/16` concurrent accepted recordings present in sealed manifest (`0` missing) | `0` missing PASS | `m3-20261128-132054-d67d01/report.json` |

### 2.5 Cloud-Native & Observability Metrics
| Capability | Measured Result | Target | Artifact |
| :--- | :--- | :---: | :--- |
| K3s Cold vs Warm Pod Pool (`40` cases ea) | `acquire_ms`: P50 `1,967.7 → 450.0 ms` (**`4.37×`**, uncontested warm hit mean `118.8 ms`), P99 `4,888.9 → 2,457.1 ms` (**`1.99×`**) · `startup_ms`: P50 `2,535 → 1,209 ms` (`2.10×`), P99 `3,353 → 2,367 ms` (`1.42×`) · `7` CAS conflicts resolved cleanly | `40/40` PASS | `m6-20261128-144949-e1e99a/report.json` |
| Hardened isolation & orphan TTL | `UID=1000`, read-only rootfs, egress blocked to `postgres:5432` ClusterIP (control pod connected), cgroup `128 MiB / 0.5 CPU`, 256 MiB OOM killed (`exit 137`) · orphan Pod deleted in `0.672 s` (`0` lingering) | `100%` PASS | `m6-20261128-144949-e1e99a/report.json` |
| KEDA `v2.16.1` dual-trigger `0→N→0` | `postgresql`: wake `4.906 s`, cycle `34.641 s` (`8/8` PASS) · `kafka`: wake `3.125 s`, cycle `33.421 s` (`8/8` PASS) | `0` err PASS | `m6-20261128-144949-e1e99a/report.json` |
| OTel W3C end-to-end linkage (M8) | Single `trace_id` (`c3193c59...`) verified across Gateway → CK → MinIO (`131,072 B`) → Recording → Eval Job (`L1: 1`) → Canary Release · 5 Prom jobs / 6 targets `up=1` · Grafana `EvoHelix` OK | `6/6` PASS | `m8-20261128-145447-8d1edd/report.json` |

### 2.6 AgentOps Specific Metrics
| Dimension | Measured Result | Target | Artifact |
| :--- | :--- | :---: | :--- |
| External write zero side-effects | `0` live write backend calls across 3×2,000 replay + unrecorded write probe | `= 0` PASS | `m3-20261128-132054-d67d01/report.json` |
| Prompt parameter drift recovery | Strict hash `0.0%` → L1+L2 **`100.0%`** (`L1=2000`, `L2_biz=2000`, `L2_sim=2000`, `L3=0`); ambiguous business-key family rejected & routed to L3 live read | `100%` PASS | `m3-20261128-132054-d67d01/report.json` |
| Frozen replay determinism | 3 rounds pass rate `[1.0, 1.0, 1.0]`, variance `0.0`, `0` response disagreements | `0.0` PASS | `m3-20261128-132054-d67d01/report.json` |
| Cross-model physical isolation | `gpt4o` throttled 90% (`100→10 QPS`) → `vllm-qwen` stayed `100.00→100.01 QPS` (`-0.011%` attenuation); post-fix steady `99.994 QPS` (`99.99%` RPM) | `< 5%` PASS | `m4-20261128-123514-bd2bc3/report.json` |
| 9:1 fairness + 100% borrowing + 4-quadrant | Equal-length `online 414 : eval 46` (`10.00%`), idle borrowing `100.0%`; 4 quadrants (`online_s/l: 294/292`, `eval_s/l: 1000/1000`) all `0` timeouts with matched short/long P95 wait (`9.72s vs 9.72s`, `28.79s vs 28.20s`) | All PASS | `m4-20261128-132504-2f211a/report.json` |

---

## 3. Production Bottlenecks Caught & Resolved During Benchmarking

1. **Per-request `http.Transport` leak (`internal/model/client.go`)**: Caught in initial M1 (`745 QPS`, 100% 502) and M2 (`13,716` HTTP 502s, `pprof inuse_space = 505.59 MB`, `bufio` 136 MB + `dialConn` 140 MB). Fixed via `sync.OnceValue` shared client + `MaxIdleConns/PerHost = 4096/2048` → M1 jumped to `17,031 QPS` (0 err), M2 502s dropped to `0`, `bufio` heap cut `6×–11×`.
2. **Third-party `Workiva/RingBuffer.Offer` false-full bug (`internal/collector/ring.go`)**: Caught in M2 (`1026/1029` capture, 3–4 spurious `queues_full` drops on CAS contention while queue was nearly empty). Replaced with 64-line typed Vyukov lock-free MPMC ring buffer → anomaly capture rose to `1029/1029 (100.00%)`, `queues_full = 0`, and M0 `CollectorOptimized` beat `Naive` on all CPU counts (`1/4/8/16`).
3. **Hot L1/L2 double Redis RTT + JSON re-parse (`internal/proxy/replay.go`)**: Caught in M3 64/128-conc run (`13.20 ms` PromQL L1 P99). Added immutable sealed-set `sync.Map` caching inside `cachedManifest` (never caching `draft/` or `live-cache/`) → warm server L1 P50 improved `11×` (`0.840 → 0.077 ms`, `99.95% < 1 ms`), L2 P99 fell `76%–81%` (`0.41 / 0.34 ms`), and 128-conc QPS grew `+31.6%` to `21,305 QPS`.
4. **Burst-drain transit-jitter 429s (`internal/inference/quota.go`)**: Caught in M4 (`2 / 48,357 = 0.0041%` 429s at burst-bucket exhaustion). Reserved 1-second burst headroom in Redis Lua (`rpm - rpm/60` when `rpm > 60`) while keeping 100% steady refill rate → `0 / 83,495 (0.000%)` 429s with `99.98%–99.99%` steady-state RPM utilization.

---

## 4. Known Boundaries & Honest Limitations

- **Single-host open-loop arrival jitter (M1)**: On a shared Windows/WSL2 laptop running Docker + generator + gateway + mock-llm + Kafka + ClickHouse, open-loop paired rounds at `1,235 QPS` showed all 4 `ΔP99` pairs `< 0.45 ms` (`+0.330 ms` median) with 0 HTTP errors, but 2 end-of-window/scheduling `dropped_arrivals` ticks out of `296,400` requests flagged `saturated=true` under the strict `dropped_arrivals == 0` check; at `3,020 QPS` median was `+0.181 ms` with 1 host-jitter pair (`+4.20 ms`).
- **Closed-loop client P99 under Little's Law (M3)**: At `c=128` closed-loop (`21,305 QPS`) with `warmup=0`, theoretical mean latency floor is `128 / 21,305 = 6.0 ms` and cold TCP dials sit inside the P99 tail (`44.66 ms` client P99), whereas server-side warm L1 handler latency is `< 0.1 ms` for `98.0%` of calls (`< 1.0 ms` for `99.95%`).
- **M4 burst-drain warmup spillover (`m4-132504`)**: Under slightly slower VM burst drain (~70s for 5,900 initial tokens vs hardcoded `sleep(60)`), ~950 initial burst tokens spilled into the first 10s of the 90s balanced observation window (`110.6 QPS`), producing an artificial `9.59%` attenuation reading even though `vllm-qwen` in the throttled run sustained `99.994 QPS` (`99.99%` RPM).
- **M5 fresh scale-up Kafka rebalance window**: Scaling `worker` immediately before submitting the 200-case bimodal job meant step-1 reply partitions had not finished rebalancing across new replicas during `workers=2` (`1.022×`), while `workers=4` reached `1.694×` and improved skew over static sharding (`2.218` vs `3.211`).
- **Mock LLM vs real GPU inference**: Controlled `mock-llm` isolates platform scheduling, memory safety, rate limiting, and failover behavior; production GPU engines (vLLM/SGLang) add KV-cache queueing variance that further increases the value of EvoHelix's per-model Kafka isolation and 4-quadrant fairness.

---

## 5. Reproducibility Appendix

```powershell
# 1. Start full stack with Windows-safe bench port override (28080-28089)
docker compose -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml -f deploy/compose.windows.yml up -d --build

# 2. Run Go unit tests & full-scale M0..M8 benchmark suites
go test ./...
python bench/run.py --suite m0
python bench/run.py --suite m1
python bench/run.py --suite m2 --concurrency 1000
python bench/run.py --suite m3
python bench/run.py --suite m4
python bench/run.py --suite m5
python bench/run.py --suite m6
python bench/run.py --suite m7
python bench/run.py --suite m8
```
