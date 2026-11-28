// Package release implements paired offline quality gates, stepped canary
// rollouts (5/25/50/100%), and fast/slow dual-path automatic circuit breaking.
package release

import (
	"fmt"
	"math"
	"sort"
)

const DefaultMetric = "pass_rate"

type Result struct {
	ID            string
	Passed        bool
	JudgeRequired bool
	JudgeScore    *float64
	Error         string
	Tokens        int64
	Calls         int64
	Errors        int64
	Latency       int64
}

type Totals struct {
	Cases   int64
	Passed  int64
	Calls   int64
	Errors  int64
	Tokens  int64
	P99     int64
	Sources map[string]int
}

type GateResult struct {
	Status    string
	Reason    string
	Baseline  Totals
	Candidate Totals
	Checks    map[string]bool
}

func validMetric(metric string) bool {
	switch metric {
	case "pass_rate", "tool_error_rate", "avg_agent_tokens", "p99_latency_ms":
		return true
	default:
		return false
	}
}

func summarizeResults(rows []Result, expectedIDs []string) (Totals, error) {
	var totals Totals
	seen := make(map[string]bool, len(rows))
	latencies := make([]int64, 0, len(rows))

	for _, r := range rows {
		if r.Error != "" {
			return totals, fmt.Errorf("case %s execution error: %s", r.ID, r.Error)
		}
		if r.JudgeRequired && r.JudgeScore == nil {
			return totals, fmt.Errorf("case %s missing judge score", r.ID)
		}
		if seen[r.ID] {
			return totals, fmt.Errorf("duplicate case %s", r.ID)
		}
		seen[r.ID] = true
		totals.Cases++
		if r.Passed {
			totals.Passed++
		}
		totals.Calls += r.Calls
		totals.Errors += r.Errors
		totals.Tokens += r.Tokens
		latencies = append(latencies, r.Latency)
	}

	if len(rows) != len(expectedIDs) || len(rows) == 0 {
		return totals, fmt.Errorf("expected %d cases, got %d", len(expectedIDs), len(rows))
	}
	for _, id := range expectedIDs {
		if !seen[id] {
			return totals, fmt.Errorf("missing case %s", id)
		}
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	totals.P99 = latencies[int(math.Ceil(0.99*float64(len(latencies))))-1]
	return totals, nil
}

// EvaluateGate checks the selected primary metric for strict improvement while
// holding all remaining applicable metrics within release safety bounds.
func EvaluateGate(primary string, baseline, candidate []Result, expectedIDs []string, usesTools bool) GateResult {
	res := GateResult{Status: "GATE_PENDING", Checks: make(map[string]bool)}
	var err error
	res.Baseline, err = summarizeResults(baseline, expectedIDs)
	if err == nil {
		res.Candidate, err = summarizeResults(candidate, expectedIDs)
	}
	if err != nil {
		res.Reason = err.Error()
		return res
	}

	base, cand := res.Baseline, res.Candidate
	if !validMetric(primary) || base.Tokens == 0 {
		res.Reason = "unknown primary metric or zero baseline token denominator"
		return res
	}

	if base.Calls == 0 || cand.Calls == 0 {
		if usesTools || base.Calls != cand.Calls || primary == "tool_error_rate" {
			res.Reason = "tool denominator missing"
			return res
		}
	} else {
		// Compare cand.Errors/cand.Calls vs base.Errors/base.Calls with exact integer cross-multiplication.
		lhs := cand.Errors * base.Calls
		rhs := base.Errors * cand.Calls
		res.Checks["tool_error_rate"] = lhs < rhs || (primary != "tool_error_rate" && lhs == rhs)
	}

	res.Checks["pass_rate"] = cand.Passed > base.Passed || (primary != "pass_rate" && cand.Passed == base.Passed)
	res.Checks["p99_latency_ms"] = cand.P99 < base.P99 || (primary != "p99_latency_ms" && cand.P99 == base.P99)
	if primary == "avg_agent_tokens" {
		res.Checks["avg_agent_tokens"] = cand.Tokens < base.Tokens
	} else {
		// Candidate token cost increase must stay strictly below +10%.
		res.Checks["avg_agent_tokens"] = 10*cand.Tokens < 11*base.Tokens
	}

	for metric, ok := range res.Checks {
		if !ok {
			res.Status = "GATE_REJECTED"
			res.Reason = metric + " outside release bounds"
			return res
		}
	}
	res.Status = "READY_FOR_CANARY"
	return res
}
