// Package scheduler owns evaluation job management, PostgreSQL step-based task
// state transitions with Fencing Token CAS, and etcd leader-elected lease recovery.
package scheduler

import (
	"encoding/json"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
)

const (
	TaskPending    = "PENDING"
	TaskRunning    = "RUNNING"
	TaskWaitingLLM = "WAITING_LLM"
	TaskSucceeded  = "SUCCEEDED"
	TaskFailed     = "FAILED"

	JobPending   = "PENDING"
	JobRunning   = "RUNNING"
	JobCompleted = "COMPLETED"
)

type Case struct {
	ID             string     `json:"case_id"`
	SourceTraceID  string     `json:"source_trace_id"`
	Input          string     `json:"input"`
	InputRef       string     `json:"input_ref,omitempty"`
	RecordingSetID string     `json:"recording_set_id,omitempty"`
	Tools          []ToolCall `json:"tools,omitempty"`
	Oracle         Oracle     `json:"oracle"`
	Code           *Code      `json:"code,omitempty"`
}

type ToolCall struct {
	Name string          `json:"name"`
	Args json.RawMessage `json:"args"`
}

type Oracle struct {
	Pattern   string          `json:"pattern,omitempty"`
	Schema    json.RawMessage `json:"schema,omitempty"`
	Rubric    string          `json:"rubric,omitempty"`
	Expected  string          `json:"expected,omitempty"`
	Model     string          `json:"model,omitempty"`
	Threshold *float64        `json:"threshold,omitempty"`
}

// JudgeThreshold defaults to 1.0 on [0, 1] when omitted; an explicit 0 remains valid.
func (o Oracle) JudgeThreshold() float64 {
	if o.Threshold == nil {
		return 1.0
	}
	return *o.Threshold
}

type Code struct {
	Files          map[string]string `json:"files"`
	Command        []string          `json:"command"`
	TimeoutSeconds int               `json:"timeout_seconds"`
}

type State struct {
	History     []model.Message `json:"history,omitempty"`
	Output      string          `json:"output,omitempty"`
	AgentTokens int             `json:"agent_tokens,omitempty"`
	JudgeTokens int             `json:"judge_tokens,omitempty"`
	ToolCalls   int             `json:"tool_calls,omitempty"`
	ToolErrors  int             `json:"tool_errors,omitempty"`
	Sources     map[string]int  `json:"sources,omitempty"`
	Occurrences map[string]int  `json:"occurrences,omitempty"`
	JudgeScore  *float64        `json:"judge_score,omitempty"`
	CodePassed  *bool           `json:"code_passed,omitempty"`
	CodeOutput  string          `json:"code_output,omitempty"`
}

type Task struct {
	ID            string
	JobID         string
	CaseID        string
	ConfigVersion string
	Worker        string
	Attempt       int64
	Step          int
	Retries       int
	Case          Case
	State         State
}

type Request struct {
	Lane        string        `json:"lane"`
	ID          string        `json:"request_id"`
	TaskID      string        `json:"task_id,omitempty"`
	Provider    string        `json:"provider"`
	ModelID     string        `json:"model_id"`
	Kind        string        `json:"kind"`
	Attempt     int64         `json:"attempt_id"`
	Step        int           `json:"current_step"`
	Input       model.Request `json:"input"`
	Deadline    time.Time     `json:"deadline"`
	SessionID   string        `json:"session_id,omitempty"`
	Traceparent string        `json:"traceparent,omitempty"`
}

type Reply struct {
	Request
	Output string      `json:"output"`
	Usage  model.Usage `json:"usage"`
	Error  string      `json:"error,omitempty"`
}

type Dataset struct {
	Cases        []Case `json:"cases"`
	JudgeVersion string `json:"judge_version,omitempty"`
}
