// Package gateway implements the online Agent gateway with session-sticky canary
// routing, SSE streaming pass-through, full-traffic metrics, and non-blocking trace capture.
package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/collector"
	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/Tsubaki-01/EvoHelix/internal/proxy"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var streamBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 16<<10)
		return &buf
	},
}

type ToolCall struct {
	Name string          `json:"name"`
	Args json.RawMessage `json:"args"`
}

type AgentRequest struct {
	SessionID string          `json:"session_id"`
	Input     string          `json:"input"`
	Tools     []ToolCall      `json:"tools,omitempty"`
	Stream    bool            `json:"stream"`
	Model     string          `json:"model,omitempty"`
	MaxTokens int             `json:"max_tokens,omitempty"`
	History   []model.Message `json:"history,omitempty"`
}

// Agent serves online /v1/agent, /v1/feedback, and Prometheus /metrics endpoints.
type Agent struct {
	Model     model.Client
	ToolBase  string
	ProxyBase string
	Tools     *proxy.ToolClient
	Capture   collector.Recorder
	Metrics   *Metrics
	Registry  *prometheus.Registry
	Router    *configcenter.Router
	Queue     func(ctx context.Context, sessionID string, req model.Request) (model.Completion, error)
}

func (a *Agent) Handler() http.Handler {
	if a.Registry == nil {
		a.Registry = prometheus.NewRegistry()
	}
	if a.Metrics == nil {
		a.Metrics = NewMetrics(a.Registry)
	}
	if a.Capture != nil {
		a.Capture.RegisterMetrics(a.Registry)
	}
	if a.Router != nil {
		a.Router.RegisterMetrics(a.Registry)
	}
	if a.Tools == nil {
		a.Tools = proxy.NewToolClient(20*time.Second, nil)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/agent", a.serveAgent)
	mux.HandleFunc("POST /v1/feedback", a.serveFeedback)
	mux.Handle("GET /metrics", promhttp.HandlerFor(a.Registry, promhttp.HandlerOpts{}))
	return mux
}

func (a *Agent) resolveRoute(w http.ResponseWriter, req AgentRequest) (Route, configcenter.Config) {
	route := Route{Version: "stable", Cohort: "control"}
	cfg := configcenter.Config{Model: req.Model}
	if a.Router != nil {
		snap := a.Router.Current()
		route.Version, route.Cohort, cfg = snap.Choose(req.SessionID)
		route.Release = snap.Release
		route.Stage = snap.Ratio
		w.Header().Set("X-Route-Revision", strconv.FormatInt(snap.Revision, 10))
	}
	if cfg.Model == "" {
		cfg.Model = "gpt4o"
	}
	w.Header().Set("X-Config-Version", route.Version)
	w.Header().Set("X-Release-ID", route.Release)
	w.Header().Set("X-Cohort", route.Cohort)
	w.Header().Set("X-Stage", strconv.Itoa(route.Stage))
	return route, cfg
}

func (a *Agent) serveAgent(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	var in AgentRequest
	if err := platform.DecodeJSON(r, &in); err != nil || in.SessionID == "" || in.Input == "" {
		platform.WriteError(w, http.StatusBadRequest, "session_id and input required")
		return
	}

	useQueue := r.URL.Query().Get("transport") == "queue"
	if useQueue && (in.Stream || a.Queue == nil) {
		platform.WriteError(w, http.StatusBadRequest, "queue transport requires stream=false and configured inference bus")
		return
	}

	route, cfg := a.resolveRoute(w, in)
	event := collector.Event{
		TraceID:        platform.TraceID(r.Context()),
		EventType:      "request_finished",
		SessionID:      in.SessionID,
		ConfigVersion:  route.Version,
		ReleaseID:      route.Release,
		Cohort:         route.Cohort,
		Stage:          route.Stage,
		Status:         "ok",
		OccurredAt:     start.UTC(),
		RecordingSetID: r.Header.Get("X-Recording-Set"),
	}

	var spanCap collector.SpanCapture
	if a.Capture != nil {
		spanCap = a.Capture.Begin(r.Context())
		spanCap.Field("input", []byte(in.Input))
	}

	toolErrs := 0
	defer func() {
		event.LatencyMS = time.Since(start).Milliseconds()
		a.Metrics.Observe(route, time.Now().Unix(), event.LatencyMS, event.Status != "ok" || toolErrs > 0, len(event.Tools), toolErrs)
		if spanCap != nil {
			spanCap.Finish(event)
		}
	}()

	history := append([]model.Message(nil), in.History...)
	occurrences := make(map[string]int, len(in.Tools))
	for i, call := range in.Tools {
		toolBase := a.ToolBase
		replayMode := r.Header.Get("X-Replay-Mode")
		if replayMode != "" && a.ProxyBase != "" {
			toolBase = a.ProxyBase
		}
		caseID := r.Header.Get("X-Case-ID")
		if caseID == "" {
			caseID = event.TraceID
		}
		fieldName := fmt.Sprintf("tool.%d", i)
		res, err := a.Tools.Call(r.Context(), toolBase, call.Name, call.Args, proxy.CallHeaders{
			Mode:         replayMode,
			RecordingSet: r.Header.Get("X-Recording-Set"),
			CaseID:       caseID,
			SourceTrace:  event.TraceID,
			ExecutionID:  r.Header.Get("X-Execution-ID"),
		}, occurrences, func(chunk []byte) {
			if spanCap != nil {
				spanCap.Field(fieldName, chunk)
			}
		})

		record := collector.Tool{Name: call.Name, Status: res.Status}
		body := res.Body
		if err != nil {
			record.ErrorType = "tool_error"
			if errors.Is(err, context.DeadlineExceeded) {
				record.ErrorType = "tool_timeout"
			}
			toolErrs++
			if event.ErrorType == "" {
				event.ToolName = call.Name
				event.ErrorType = record.ErrorType
			}
			if body == "" {
				body = err.Error()
			}
		}
		event.Tools = append(event.Tools, record)
		history = append(history, model.Message{Role: "user", Content: call.Name + " result: " + body})
	}

	modelReq := model.Request{
		Model:     cfg.Model,
		Messages:  configcenter.BuildMessages(cfg, in.Input, history),
		Stream:    in.Stream,
		MaxTokens: in.MaxTokens,
	}

	if useQueue {
		completion, err := a.Queue(r.Context(), in.SessionID, modelReq)
		if err != nil {
			event.Status = "error"
			event.ErrorType = "model_error"
			platform.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
		platform.WriteJSON(w, http.StatusOK, completion)
		return
	}

	a.streamUpstream(w, r, modelReq, route, start, &event)
}

func (a *Agent) streamUpstream(w http.ResponseWriter, r *http.Request, req model.Request, route Route, start time.Time, event *collector.Event) {
	upstream, err := a.Model.Do(r.Context(), req)
	if err != nil {
		event.Status = "error"
		event.ErrorType = "model_error"
		status := http.StatusBadGateway
		var httpErr *model.HTTPError
		if errors.As(err, &httpErr) {
			status = httpErr.Status
		}
		platform.WriteError(w, status, err.Error())
		return
	}
	defer upstream.Body.Close()

	if ct := upstream.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	ctrl := http.NewResponseController(w)
	bufPtr := streamBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer streamBufPool.Put(bufPtr)

	gotFirst := false
	for {
		n, readErr := upstream.Body.Read(buf)
		if n > 0 {
			if !gotFirst {
				event.TTFTMS = time.Since(start).Milliseconds()
				if req.Stream {
					a.Metrics.ObserveTTFT(route, event.TTFTMS)
				}
				gotFirst = true
			}
			if _, writeErr := w.Write(buf[:n]); writeErr != nil {
				event.Status = "error"
				event.ErrorType = "stream_write"
				return
			}
			if req.Stream {
				if flushErr := ctrl.Flush(); flushErr != nil {
					event.Status = "error"
					event.ErrorType = "stream_write"
					return
				}
			}
		}
		if readErr != nil {
			if readErr != io.EOF {
				event.Status = "error"
				event.ErrorType = "upstream_read"
			}
			return
		}
	}
}

func (a *Agent) serveFeedback(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Route
		TraceID   string `json:"trace_id"`
		SessionID string `json:"session_id"`
	}
	if err := platform.DecodeJSON(r, &in); err != nil || strings.TrimSpace(in.TraceID) == "" {
		platform.WriteError(w, http.StatusBadRequest, "source trace_id required")
		return
	}
	a.Metrics.Feedback(in.Route)
	if a.Capture != nil {
		a.Capture.Begin(r.Context()).Finish(collector.Event{
			TraceID:       in.TraceID,
			OccurredAt:    time.Now().UTC(),
			EventType:     "feedback",
			SessionID:     in.SessionID,
			ErrorType:     "thumbs_down",
			ConfigVersion: in.Version,
			ReleaseID:     in.Release,
			Cohort:        in.Cohort,
			Stage:         in.Stage,
			Status:        "feedback",
		})
	}
	w.WriteHeader(http.StatusAccepted)
}
