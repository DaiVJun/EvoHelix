package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"testing"
	"time"
)

func TestInvalidOptions(t *testing.T) {
	for _, args := range [][]string{{"hotpath", "-concurrency=0"}, {"sse", "-slow-rate=2"}, {"replay", "-mode=oops"}, {"hotpath", "-duration=0s"}} {
		if _, e := parse(args); e == nil {
			t.Fatalf("accepted %v", args)
		}
	}
}
func TestDeterministicMixAndTrace(t *testing.T) {
	var bodies []any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-01$`).MatchString(r.Header.Get("traceparent")) {
			t.Error("invalid traceparent")
		}
		var v any
		json.NewDecoder(r.Body).Decode(&v)
		bodies = append(bodies, v)
		w.Header().Set("X-Trace-ID", "received")
		w.Write([]byte("ok"))
	}))
	defer srv.Close()
	o := options{url: srv.URL, payload: 32, seed: 12, anomaly: .5}
	a := execute(srv.Client(), o, 5, "")
	b := execute(srv.Client(), o, 5, "")
	if !reflect.DeepEqual(bodies[0], bodies[1]) || a.Anomaly != b.Anomaly || a.Trace != "received" {
		t.Fatal(a, b, bodies)
	}
}
func TestSSETiming(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Write([]byte(": comment\n\n"))
		w.(http.Flusher).Flush()
		time.Sleep(20 * time.Millisecond)
		w.Write([]byte("data: hello\n\n"))
		w.(http.Flusher).Flush()
		time.Sleep(20 * time.Millisecond)
		w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer srv.Close()
	s := execute(srv.Client(), options{url: srv.URL, payload: 4, stream: true}, 0, "")
	if s.Error != "" || s.TTFT < 15 || s.Latency < s.TTFT+15 {
		t.Fatal(s)
	}
}
func TestReplayHeaders(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/tools/read" || r.Header.Get("X-Case-ID") != "case-000001" || r.Header.Get("X-Occurrence") != "0" {
			t.Error(r.URL, r.Header)
		}
		w.Header().Set("X-Replay-Source", "L1")
		w.Write([]byte("{}"))
	}))
	defer srv.Close()
	s := execute(srv.Client(), options{command: "replay", url: srv.URL, tool: "read", cases: 2, mode: "replay", set: "test"}, 3, "")
	if s.Source != "L1" {
		t.Fatal(s)
	}
}
func TestDroppedArrivalsAndErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { time.Sleep(20 * time.Millisecond); w.WriteHeader(503) }))
	defer srv.Close()
	rows, dropped, _, _ := phase(srv.Client(), options{url: srv.URL, payload: 1, concurrency: 1, rate: 500}, 60*time.Millisecond, "")
	if dropped == 0 || len(rows) == 0 || rows[0].Error == "" {
		t.Fatal(dropped, rows)
	}
}
