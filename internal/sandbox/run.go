package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/scheduler"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"
)

type execResult struct {
	CASConflicts int    `json:"cas_conflicts"`
	ExitCode     int    `json:"exit_code"`
	Output       string `json:"output"`
	TimedOut     bool   `json:"timed_out"`
	StartedMS    int64  `json:"started_unix_ms"`
	DurationMS   int64  `json:"duration_ms"`
	UID          string `json:"pod_uid"`
	StartupMS    int64  `json:"startup_ms"`
	Waited       bool   `json:"pool_wait"`
	Mode         string `json:"mode"`
}

func (p *Pool) waitPodReady(ctx context.Context, pod *v1.Pod) error {
	for !isPodReady(pod) {
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-p.notify:
			timer.Stop()
		case <-timer.C:
		}
		latest, err := p.pods.Get(ctx, pod.Name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if latest.Status.Phase == v1.PodFailed || latest.Status.Phase == v1.PodSucceeded {
			return fmt.Errorf("sandbox pod ended before ready: %s", latest.Status.Phase)
		}
		pod = latest
	}
	return nil
}

func (p *Pool) execInPod(ctx context.Context, pod *v1.Pod, code *scheduler.Code, until time.Time) (execResult, error) {
	req := p.restAPI.Post().
		Resource("pods").
		Name(pod.Name).
		Namespace(p.cfg.Namespace).
		SubResource("exec")
	req.VersionedParams(&v1.PodExecOptions{
		Container: "sandbox",
		Command:   []string{"python", "/opt/evohelix/run.py"},
		Stdin:     true,
		Stdout:    true,
		Stderr:    true,
	}, scheme.ParameterCodec)

	// Prefer modern WebSocket executor with automatic fallback to SPDY on older clusters.
	wsExec, err := remotecommand.NewWebSocketExecutor(p.restCfg, http.MethodGet, req.URL().String())
	if err != nil {
		return execResult{}, err
	}
	spdyExec, err := remotecommand.NewSPDYExecutor(p.restCfg, http.MethodPost, req.URL())
	if err != nil {
		return execResult{}, err
	}
	executor, err := remotecommand.NewFallbackExecutor(wsExec, spdyExec, func(err error) bool { return err != nil })
	if err != nil {
		return execResult{}, err
	}

	seconds := time.Until(until).Seconds() - 0.25
	if seconds <= 0 {
		return execResult{}, context.DeadlineExceeded
	}
	payload, err := json.Marshal(struct {
		Files   map[string]string `json:"files"`
		Command []string          `json:"command"`
		Seconds float64           `json:"seconds"`
	}{code.Files, code.Command, seconds})
	if err != nil {
		return execResult{}, err
	}

	var stdout, stderr bytes.Buffer
	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin:  bytes.NewReader(payload),
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if err != nil {
		return execResult{}, fmt.Errorf("exec %s: %w: %s", pod.Name, err, stderr.String())
	}
	var res execResult
	return res, json.Unmarshal(stdout.Bytes(), &res)
}

// Run leases a single-use sandbox Pod, runs the code assertion, and destroys the Pod on exit.
func (p *Pool) Run(ctx context.Context, task scheduler.Task) (bool, string, error) {
	code := task.Case.Code
	if code == nil || len(code.Command) == 0 {
		return false, "", errors.New("code case requires an executable command")
	}
	start := time.Now()
	timeoutSec := code.TimeoutSeconds
	if timeoutSec <= 0 {
		timeoutSec = 10
	}
	until := start.Add(min(29*time.Second, time.Duration(timeoutSec)*time.Second))
	stepCtx, cancel := context.WithDeadline(ctx, until)
	defer cancel()

	var pod *v1.Pod
	var waited bool
	var conflicts int
	var err error
	if p.cfg.Mode == "cold" {
		spec := p.buildPodSpec()
		annotateLease(spec, task, until.Add(time.Second))
		pod, err = p.pods.Create(stepCtx, spec, metav1.CreateOptions{})
	} else {
		pod, waited, conflicts, err = p.acquireWarmPod(stepCtx, task, until.Add(time.Second))
	}
	if err != nil {
		return false, "", fmt.Errorf("acquire sandbox: %w", err)
	}
	defer func() {
		releaseCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer stop()
		if err := p.deletePod(releaseCtx, pod); err != nil {
			slog.Warn("sandbox.delete_failed", "pod_uid", pod.UID, "error", err)
		}
	}()

	slog.InfoContext(ctx, "sandbox.leased", "task_id", task.ID, "attempt", task.Attempt, "pod_uid", pod.UID, "mode", p.cfg.Mode)
	if p.cfg.Mode == "cold" {
		if err := p.waitPodReady(stepCtx, pod); err != nil {
			return false, "", err
		}
	}

	p.acquireMS.WithLabelValues(p.cfg.Mode, strconv.FormatBool(waited)).Observe(float64(time.Since(start).Milliseconds()))
	res, err := p.execInPod(stepCtx, pod, code, until)
	if err != nil {
		return false, "", err
	}
	res.UID = string(pod.UID)
	res.Mode = p.cfg.Mode
	res.Waited = waited
	res.CASConflicts = conflicts
	res.StartupMS = res.StartedMS - start.UnixMilli()

	raw, err := json.Marshal(res)
	if err != nil {
		return false, "", err
	}
	slog.InfoContext(ctx, "sandbox.result",
		"task_id", task.ID, "pod_uid", pod.UID, "exit_code", res.ExitCode,
		"startup_ms", res.StartupMS, "duration_ms", res.DurationMS, "timed_out", res.TimedOut,
	)
	if res.TimedOut {
		return false, string(raw), fmt.Errorf("sandbox step timed out: %s", raw)
	}
	return res.ExitCode == 0, string(raw), nil
}
