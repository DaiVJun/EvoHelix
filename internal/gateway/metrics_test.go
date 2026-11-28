package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/collector"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/prometheus/client_golang/prometheus"
)

func TestTTFTOnlyStreamingFirstChunk(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stream bool
		body   string
		count  uint64
	}{
		{"stream", true, strings.Repeat("x", 64<<10), 1}, {"nonstream", false, "response", 0}, {"empty", true, "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(tc.body)) }))
			defer upstream.Close()
			reg := prometheus.NewRegistry()
			a := Agent{Model: model.Client{BaseURL: upstream.URL}, Metrics: NewMetrics(reg)}
			route := Route{Release: "r", Stage: 10, Version: "v", Cohort: "canary"}
			a.streamUpstream(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil).WithContext(context.Background()), model.Request{Stream: tc.stream}, route, time.Now(), &collector.Event{})
			families, err := reg.Gather()
			if err != nil {
				t.Fatal(err)
			}
			var count uint64
			for _, f := range families {
				if f.GetName() == "evohelix_gateway_ttft_ms" {
					for _, m := range f.Metric {
						count += m.GetHistogram().GetSampleCount()
						labels := map[string]string{}
						for _, l := range m.Label {
							labels[l.GetName()] = l.GetValue()
						}
						if labels["release"] != "r" || labels["stage"] != "10" || labels["version"] != "v" || labels["cohort"] != "canary" {
							t.Fatalf("labels=%v", labels)
						}
					}
				}
			}
			if count != tc.count {
				t.Fatalf("count=%d want %d", count, tc.count)
			}
		})
	}
}
