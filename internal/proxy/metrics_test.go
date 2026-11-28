package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestCallMetricsTiersAndSources(t *testing.T) {
	svc, in := replayFixture(t)
	reg := prometheus.NewRegistry()
	svc.RegisterMetrics(reg)
	for _, tc := range []struct{ tool, args, tier, source string }{
		{"read", `{"id":"42","query":"red shoes"}`, "L1", "L1"},
		{"read", `{"id":"42","query":"blue shoes"}`, "L2_biz", "L2"},
		{"read", `{"query":"red shoes"}`, "L2_sim", "L2"},
		{"read", `{"id":"99","query":"unrelated"}`, "L3_live_read", "live_read"},
		{"write", `{"value":1}`, "L3_write_mock", "mock_write"},
	} {
		t.Run(tc.tier, func(t *testing.T) {
			in.Tool, in.Args = tc.tool, json.RawMessage(tc.args)
			resp, err := svc.Call(context.Background(), in, func(context.Context, Invocation) (Response, error) {
				return Response{Status: 200, Body: json.RawMessage(`{}`)}, nil
			})
			if err != nil || resp.Source != tc.source {
				t.Fatalf("source=%s err=%v", resp.Source, err)
			}
		})
	}
	in.Tool, in.Args = "read", json.RawMessage(`{"id":"error","query":"failure"}`)
	_, err := svc.Call(context.Background(), in, func(context.Context, Invocation) (Response, error) { return Response{}, errors.New("upstream failed") })
	if err == nil {
		t.Fatal("expected error")
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"evohelix_proxy_requests_total", "evohelix_proxy_latency_ms"} {
		seen := map[string]bool{}
		for _, f := range families {
			if f.GetName() != name {
				continue
			}
			for _, m := range f.Metric {
				labels := map[string]string{}
				for _, l := range m.Label {
					labels[l.GetName()] = l.GetValue()
				}
				tier := labels["tier"]
				seen[tier] = true
				mode := "replay"
				if tier == "record" {
					mode = "record"
				}
				if labels["mode"] != mode {
					t.Fatalf("labels=%v", labels)
				}
				if name == "evohelix_proxy_requests_total" && m.GetCounter().GetValue() != 1 {
					t.Fatalf("counter=%v", m)
				}
				if name == "evohelix_proxy_latency_ms" && m.GetHistogram().GetSampleCount() != 1 {
					t.Fatalf("histogram=%v", m)
				}
			}
		}
		for _, tier := range []string{"record", "L1", "L2_biz", "L2_sim", "L3_live_read", "L3_write_mock", "error"} {
			if !seen[tier] {
				t.Errorf("%s missing %s", name, tier)
			}
		}
	}
}
