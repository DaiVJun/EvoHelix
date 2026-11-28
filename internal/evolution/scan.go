package evolution

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/Tsubaki-01/EvoHelix/internal/collector"
	"github.com/Tsubaki-01/EvoHelix/internal/storage"
)

type traceRow struct {
	ID       string `json:"event_id"`
	Trace    string `json:"trace_id"`
	Kind     string `json:"event_type"`
	Error    string `json:"error_type"`
	Tool     string `json:"tool_name"`
	Input    string `json:"input"`
	InputRef string `json:"input_ref"`
	State    string `json:"input_state"`
	Set      string `json:"recording_set_id"`
	ToolData string `json:"tools"`
	Status   string `json:"status"`
	Slow     uint8  `json:"slow"`
	Recent   uint8  `json:"recent"`
}

type badcase struct {
	source    traceRow
	errorType string
	tool      string
	tools     []collector.Tool
}

// scanBadcases queries ClickHouse for recent errors, slow traces, tool failures,
// and negative feedback events (also loading the source request for late feedback).
func scanBadcases(ctx context.Context, ck *storage.ClickHouse, windowSeconds int, slowThresholdMS int64) ([]badcase, error) {
	if windowSeconds <= 0 {
		return nil, fmt.Errorf("window_seconds must be positive")
	}
	if slowThresholdMS <= 0 {
		slowThresholdMS = 1000
	}
	query := fmt.Sprintf(`
WITH suspects AS (
    SELECT trace_id
    FROM traces
    WHERE occurred_at >= now() - INTERVAL %d SECOND
      AND (
          error_type != ''
          OR event_type = 'feedback'
          OR status = 'error'
          OR latency_ms >= %d
          OR arrayExists(x -> JSONExtractString(x, 'error_type') != '', JSONExtractArrayRaw(tools))
      )
)
SELECT
    event_id, trace_id, event_type, error_type, tool_name,
    input, ifNull(input_ref, '') AS input_ref, input_state,
    recording_set_id, tools, status,
    toUInt8(latency_ms >= %d) AS slow,
    toUInt8(occurred_at >= now() - INTERVAL %d SECOND) AS recent
FROM traces
WHERE trace_id IN suspects
ORDER BY occurred_at, event_id
LIMIT 1 BY event_id
FORMAT JSONEachRow`, windowSeconds, slowThresholdMS, slowThresholdMS, windowSeconds)

	var recentEvents []traceRow
	sources := make(map[string]traceRow)
	err := ck.QueryJSONEachRow(ctx, query, func(line []byte) error {
		var row traceRow
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		if row.Kind == "request_finished" {
			sources[row.Trace] = row
		}
		if row.Recent != 0 {
			recentEvents = append(recentEvents, row)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	var out []badcase
	for _, ev := range recentEvents {
		src, ok := sources[ev.Trace]
		if !ok {
			src = ev
		}
		var tools []collector.Tool
		if src.ToolData != "" {
			if err := json.Unmarshal([]byte(src.ToolData), &tools); err != nil {
				return nil, err
			}
		}
		switch {
		case ev.Error != "":
			out = append(out, badcase{source: src, errorType: ev.Error, tool: ev.Tool, tools: tools})
		case ev.Status == "error":
			out = append(out, badcase{source: src, errorType: "request_error", tool: ev.Tool, tools: tools})
		case ev.Slow != 0:
			out = append(out, badcase{source: src, errorType: "slow", tool: ev.Tool, tools: tools})
		}
		if ev.Kind == "request_finished" {
			for _, call := range tools {
				if call.ErrorType != "" && (call.ErrorType != ev.Error || call.Name != ev.Tool) {
					out = append(out, badcase{source: src, errorType: call.ErrorType, tool: call.Name, tools: tools})
				}
			}
		}
	}
	return out, nil
}
