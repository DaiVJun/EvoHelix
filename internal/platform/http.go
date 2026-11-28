package platform

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// Handler wraps an HTTP handler with W3C OpenTelemetry trace propagation and
// X-Trace-ID response headers. Request logs emit at DEBUG level to avoid
// synchronous stderr contention on high-QPS paths.
func Handler(h http.Handler) http.Handler {
	return otelhttp.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceID := TraceID(r.Context())
		w.Header().Set("X-Trace-ID", traceID)
		if r.URL.Path != "/metrics" {
			slog.DebugContext(r.Context(), "http.request", "method", r.Method, "path", r.URL.Path, "trace_id", traceID)
		}
		h.ServeHTTP(w, r)
	}), "http.server", otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
		return r.Method + " " + r.URL.Path
	}))
}

// Client returns a pooled HTTP client instrumented with OpenTelemetry trace propagation.
func Client(timeout time.Duration) *http.Client {
	base := http.DefaultTransport.(*http.Transport).Clone()
	base.MaxIdleConns = 4096
	base.MaxIdleConnsPerHost = 2048
	base.IdleConnTimeout = 90 * time.Second
	return &http.Client{
		Timeout:   timeout,
		Transport: otelhttp.NewTransport(base),
	}
}

// Serve starts an HTTP server until SIGINT/SIGTERM and shuts it down gracefully.
func Serve(addr string, h http.Handler) error {
	ctx, cancel := Signal()
	defer cancel()
	return ServeContext(ctx, addr, h)
}

// ServeContext runs an HTTP server until ctx is cancelled, then drains in-flight requests.
func ServeContext(ctx context.Context, addr string, h http.Handler) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           Handler(h),
		ReadHeaderTimeout: 10 * time.Second,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		drain, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		if err := srv.Shutdown(drain); err != nil {
			_ = srv.Close()
		}
	}()
	err := srv.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		<-done
		return nil
	}
	return err
}

// DecodeJSON decodes a single JSON value from r.Body into dst.
func DecodeJSON(r *http.Request, dst any) error {
	return json.NewDecoder(r.Body).Decode(dst)
}

// WriteJSON encodes v as JSON with the given HTTP status code.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Warn("http.write_json", "error", err)
	}
}

// WriteError writes a plain-text HTTP error response.
func WriteError(w http.ResponseWriter, status int, msg string) {
	http.Error(w, msg, status)
}
