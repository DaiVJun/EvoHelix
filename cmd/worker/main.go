// worker dynamically claims PENDING tasks, consumes Kafka model replies,
// executes replay-proxy and sandbox steps, and drains gracefully on SIGTERM.
package main

import (
	"context"
	"log"
	"net/http"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/engine"
	"github.com/Tsubaki-01/EvoHelix/internal/inference"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/proxy"
	"github.com/Tsubaki-01/EvoHelix/internal/sandbox"
	"github.com/Tsubaki-01/EvoHelix/internal/scheduler"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	ctx, cancel := platform.Signal()
	defer cancel()

	db, err := storage.OpenPostgres(ctx, storage.PostgresConfigFromEnv())
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	etcd, err := storage.OpenEtcd(storage.EtcdConfigFromEnv())
	if err != nil {
		log.Fatal(err)
	}
	defer etcd.Close()

	objects, err := storage.OpenObjects(storage.MinIOConfigFromEnv())
	if err != nil {
		log.Fatal(err)
	}

	models, err := model.LoadRegistryFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	policies, err := proxy.LoadPolicies(platform.Env("TOOL_POLICIES_FILE", ""))
	if err != nil {
		log.Fatal(err)
	}

	slots, err := platform.EnvInt("WORKER_SLOTS", 4)
	if err != nil || slots < 1 {
		log.Fatal("WORKER_SLOTS must be a positive integer")
	}
	timeout, err := platform.EnvDuration("MODEL_STEP_TIMEOUT", 2*time.Minute)
	if err != nil || timeout <= 0 {
		log.Fatal("MODEL_STEP_TIMEOUT must be a positive duration")
	}

	cache := storage.OpenRedis(storage.RedisConfigFromEnv())
	defer cache.Close()

	infBus, err := inference.Open(platform.KafkaBrokers(), cache, models)
	if err != nil {
		log.Fatal(err)
	}
	defer infBus.Close()

	store := &scheduler.Store{DB: db, Metrics: scheduler.NewStoreMetrics()}
	reg := prometheus.NewRegistry()
	store.Metrics.RegisterMetrics(reg)
	runner := &engine.Engine{
		Store:  store,
		Models: models,
		Config: func(c context.Context, version string) (configcenter.Config, error) {
			return configcenter.Get(c, etcd, version)
		},
		ReadObject:   objects.Get,
		Tools:        proxy.NewToolClient(45*time.Second, policies),
		ProxyURL:     platform.Env("REPLAY_PROXY_URL", "http://localhost:8084"),
		ModelTimeout: timeout,
	}

	if platform.EnvBool("SANDBOX_ENABLED", false) {
		sbxCfg, err := sandbox.ConfigFromEnv()
		if err != nil {
			log.Fatal(err)
		}
		pool, err := sandbox.Open(sbxCfg)
		if err != nil {
			log.Fatal(err)
		}
		if err := pool.Start(ctx); err != nil {
			log.Fatal(err)
		}
		runner.RunCode = pool.Run
		pool.RegisterMetrics(reg)
	}

	if addr := platform.Env("WORKER_METRICS_ADDR", ""); addr != "" {
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
		go func() {
			if err := platform.ServeContext(ctx, addr, mux); err != nil {
				log.Fatal(err)
			}
		}()
	}

	worker := engine.Worker{
		Engine:   runner,
		Registry: etcd,
		Slots:    slots,
		Replies:  infBus.EvalReplies,
	}
	if err := worker.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
