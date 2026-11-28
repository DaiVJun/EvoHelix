package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
)

var copyBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 16<<10)
		return &buf
	},
}

// CallHeaders carries recording/replay routing metadata for a tool invocation.
type CallHeaders struct {
	Mode         string
	RecordingSet string
	CaseID       string
	SourceTrace  string
	ExecutionID  string
}

// CallResult is the structured outcome of invoking a tool via HTTP or replay-proxy.
type CallResult struct {
	Status       int
	Body         string
	ReplaySource string
}

// ToolClient invokes HTTP tools directly or through replay-proxy, tracking logical
// sequence and business-key occurrences consistently across gateway and worker.
type ToolClient struct {
	HTTP     *http.Client
	Policies *PolicyRegistry
}

func NewToolClient(timeout time.Duration, policies *PolicyRegistry) *ToolClient {
	if policies == nil {
		policies = DefaultPolicies()
	}
	return &ToolClient{
		HTTP:     platform.Client(timeout),
		Policies: policies,
	}
}

// Call executes one tool request, updates occurrences in place, and streams response
// fragments into onChunk when non-nil.
func (c *ToolClient) Call(
	ctx context.Context,
	baseURL string,
	tool string,
	args json.RawMessage,
	hdr CallHeaders,
	occurrences map[string]int,
	onChunk func([]byte),
) (CallResult, error) {
	policies := c.Policies
	if policies == nil {
		policies = DefaultPolicies()
	}
	exactKey, bizKey, err := policies.SequenceKeys(tool, args)
	if err != nil {
		return CallResult{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(baseURL, "/")+"/tools/"+tool, bytes.NewReader(args))
	if err != nil {
		return CallResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	setHeaderIfNonEmpty(req.Header, "X-Replay-Mode", hdr.Mode)
	setHeaderIfNonEmpty(req.Header, "X-Recording-Set", hdr.RecordingSet)
	setHeaderIfNonEmpty(req.Header, "X-Case-ID", hdr.CaseID)
	setHeaderIfNonEmpty(req.Header, "X-Source-Trace", hdr.SourceTrace)
	setHeaderIfNonEmpty(req.Header, "X-Execution-ID", hdr.ExecutionID)
	req.Header.Set("X-Occurrence", strconv.Itoa(occurrences[exactKey]))
	if bizKey != "" {
		req.Header.Set("X-Business-Occurrence", strconv.Itoa(occurrences[bizKey]))
	}

	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = platform.Client(30 * time.Second)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return CallResult{}, err
	}
	defer resp.Body.Close()

	bufPtr := copyBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer copyBufPool.Put(bufPtr)

	var body strings.Builder
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			body.Write(buf[:n])
			if onChunk != nil {
				onChunk(buf[:n])
			}
		}
		if readErr != nil {
			if readErr != io.EOF {
				return CallResult{}, readErr
			}
			break
		}
	}

	occurrences[exactKey]++
	if bizKey != "" {
		occurrences[bizKey]++
	}

	out := CallResult{
		Status:       resp.StatusCode,
		Body:         body.String(),
		ReplaySource: resp.Header.Get("X-Replay-Source"),
	}
	if resp.StatusCode >= 400 {
		return out, fmt.Errorf("tool %s HTTP %d", tool, resp.StatusCode)
	}
	return out, nil
}

func setHeaderIfNonEmpty(h http.Header, key, val string) {
	if val != "" {
		h.Set(key, val)
	}
}
