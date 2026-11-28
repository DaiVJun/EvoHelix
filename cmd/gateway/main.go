// gateway serves online Agent requests with session-sticky canary routing,
// memory-safe tail-sampled trace capture, and optional queued inference.
package main

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	_ "net/http/pprof"
	"os"
	"strconv"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/collector"
	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/gateway"
	"github.com/Tsubaki-01/EvoHelix/internal/inference"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/proxy"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
)

func run() error {
	ctx, cancel := platform.Signal()
	defer cancel()

	var budget int64
	if raw := platform.Env("COLLECTOR_BUDGET_BYTES", ""); raw != "" {
		var err error
		budget, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || budget <= 0 {
			return fmt.Errorf("COLLECTOR_BUDGET_BYTES must be a positive int64, got %q", raw)
		}
	}

	policies, err := proxy.LoadPolicies(platform.Env("TOOL_POLICIES_FILE", ""))
	if err != nil {
		return err
	}
	agent := &gateway.Agent{
		Model:     model.Client{BaseURL: platform.Env("MODEL_BASE_URL", "http://localhost:18080/v1"), HTTP: platform.Client(0)},
		ToolBase:  platform.Env("TOOL_BASE_URL", "http://localhost:8083"),
		ProxyBase: platform.Env("REPLAY_PROXY_URL", "http://localhost:8084"),
		Tools:     proxy.NewToolClient(20*time.Second, policies),
	}

	mode := platform.Env("COLLECTOR_MODE", "optimized")
	if mode != "off" {
		sink, err := collector.OpenKafkaSink(platform.KafkaBrokers())
		if err != nil {
			return err
		}
		defer sink.Close()

		objects, err := storage.OpenObjects(storage.MinIOConfigFromEnv())
		if err != nil {
			return err
		}

		wal, err := collector.OpenWAL(platform.Env("WAL_DIR", "var/gateway-wal"), 512<<20, 128<<20)
		if err != nil {
			return err
		}
		slow, err := platform.EnvDuration("SLOW_THRESHOLD", time.Second)
		if err != nil {
			return err
		}
		agent.Capture = collector.New(sink, wal, objects, collector.Options{Slow: slow, Budget: budget})
		defer func() {
			drainCtx, stop := context.WithTimeout(context.Background(), 20*time.Second)
			defer stop()
			if err := agent.Capture.Close(drainCtx); err != nil {
				slog.Warn("gateway.collector_close", "error", err)
			}
		}()
	}

	if platform.EnvBool("QUEUE_TRANSPORT_ENABLED", true) {
		models, err := model.LoadRegistryFromEnv()
		if err != nil {
			return err
		}
		cache := storage.OpenRedis(storage.RedisConfigFromEnv())
		defer cache.Close()

		infBus, err := inference.Open(platform.KafkaBrokers(), cache, models)
		if err != nil {
			return err
		}
		agent.Queue = infBus.Online

		replyCtx, stopReplies := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			for replyCtx.Err() == nil {
				if err := infBus.OnlineReplies(replyCtx); err != nil && replyCtx.Err() == nil {
					slog.Warn("gateway.online_replies", "error", err)
					select {
					case <-replyCtx.Done():
					case <-time.After(time.Second):
					}
				}
			}
		}()
		defer func() {
			stopReplies()
			<-done
			infBus.Close()
		}()
	}

	if pprofAddr := os.Getenv("PPROF_ADDR"); pprofAddr != "" {
		go func() {
			if err := platform.ServeContext(ctx, pprofAddr, http.DefaultServeMux); err != nil {
				slog.Warn("gateway.pprof", "error", err)
			}
		}()
	}

	if platform.EnvBool("ROUTING_ENABLED", false) {
		etcd, err := storage.OpenEtcd(storage.EtcdConfigFromEnv())
		if err != nil {
			return err
		}
		defer etcd.Close()

		agent.Router, err = configcenter.NewRouter(ctx, etcd, platform.Env("STABLE_SNAPSHOT", "var/stable.json"))
		if err != nil {
			return err
		}
		go agent.ReportLoop(ctx, platform.Env("CONTROLLER_URL", "http://localhost:8088"), platform.Env("GATEWAY_ID", "gateway"))
	}

	return platform.ServeContext(ctx, platform.Env("LISTEN_ADDR", ":8080"), agent.Handler())
}

func main() {
	if err := run(); err != nil {
		log.Fatal(fmt.Errorf("gateway: %w", err))
	}
}
