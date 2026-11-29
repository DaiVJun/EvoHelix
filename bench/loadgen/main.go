// loadgen runs reproducible HTTP workloads using only the Go standard library.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"runtime"
	"runtime/metrics"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type options struct {
	command, url, out, set, tool, mode    string
	rate, anomaly, fail, feedback, slow   float64
	concurrency, payload, requests, cases int
	duration, warmup                      time.Duration
	seed                                  int64
	stream, drift                         bool
}

func parse(args []string) (options, error) {
	o := options{}
	if len(args) == 0 {
		return o, fmt.Errorf("expected hotpath, sse or replay")
	}
	o.command = args[0]
	if o.command != "hotpath" && o.command != "sse" && o.command != "replay" {
		return o, fmt.Errorf("unknown subcommand %q", o.command)
	}
	f := flag.NewFlagSet(o.command, flag.ContinueOnError)
	f.StringVar(&o.url, "url", "http://localhost:8080/v1/agent", "complete target URL (replay: service base URL)")
	f.StringVar(&o.out, "out", "", "output JSON file; stdout when empty")
	f.IntVar(&o.concurrency, "concurrency", 32, "number of request workers")
	f.Int64Var(&o.seed, "seed", 1, "deterministic workload seed")
	if o.command == "replay" {
		f.IntVar(&o.requests, "requests", 2000, "total requests")
		f.IntVar(&o.cases, "case-count", 2000, "distinct cases")
		f.StringVar(&o.set, "set", "bench", "recording set")
		f.StringVar(&o.tool, "tool", "read", "tool name")
		f.StringVar(&o.mode, "mode", "replay", "record or replay")
		f.BoolVar(&o.drift, "drift", false, "vary volatile fields and query phrasing")
	} else {
		f.DurationVar(&o.duration, "duration", 30*time.Second, "measurement admission window; in-flight requests drain afterward")
		f.DurationVar(&o.warmup, "warmup", 15*time.Second, "excluded warmup window")
		f.IntVar(&o.payload, "payload-bytes", 1024, "input string byte length")
		if o.command == "hotpath" {
			f.Float64Var(&o.rate, "rate", 0, "target QPS; zero means closed loop")
			f.BoolVar(&o.stream, "stream", false, "request SSE")
			f.Float64Var(&o.anomaly, "anomaly-rate", 0, "tool failure probability")
		} else {
			o.stream = true
			f.Float64Var(&o.fail, "tool-fail-rate", 0.01, "tool failure probability")
			f.Float64Var(&o.feedback, "feedback-rate", 0.01, "negative feedback probability")
			f.Float64Var(&o.slow, "slow-rate", 0.01, "1200ms tool delay probability")
		}
	}
	if err := f.Parse(args[1:]); err != nil {
		return o, err
	}
	if f.NArg() != 0 || o.concurrency < 1 || o.rate < 0 || math.IsNaN(o.rate) || math.IsInf(o.rate, 0) {
		return o, fmt.Errorf("invalid concurrency, rate or positional arguments")
	}
	if o.command == "replay" {
		if o.requests < 1 || o.cases < 1 || (o.mode != "record" && o.mode != "replay") {
			return o, fmt.Errorf("invalid replay requests, case-count or mode")
		}
	} else if o.duration <= 0 || o.warmup < 0 || o.payload < 1 {
		return o, fmt.Errorf("invalid duration, warmup or payload-bytes")
	}
	for _, p := range []float64{o.anomaly, o.fail, o.feedback, o.slow} {
		if math.IsNaN(p) || p < 0 || p > 1 {
			return o, fmt.Errorf("probabilities must be in [0,1]")
		}
	}
	return o, nil
}

// Counter-based randomness makes mix independent of goroutine scheduling.
func mix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
func chance(seed int64, id uint64, lane uint64, p float64) bool {
	return float64(mix(uint64(seed)^mix(id)^lane)>>11)/float64(uint64(1)<<53) < p
}

type sample struct {
	Status  int     `json:"status"`
	Latency float64 `json:"latency_ms"`
	TTFT    float64 `json:"ttft_ms"`
	Trace   string  `json:"trace_id"`
	Source  string  `json:"source,omitempty"`
	Error   string  `json:"error,omitempty"`
	Anomaly bool    `json:"anomaly"`
}

func execute(c *http.Client, o options, id uint64, runID string) sample {
	s := sample{TTFT: -1}
	trace := fmt.Sprintf("%016x%016x", mix(uint64(o.seed)^id), mix(id^uint64(o.seed)^0xa73))
	// Trace identities are run-specific; payloads and anomaly decisions remain paired.
	if runID != "" {
		trace = runID + trace[16:]
	}
	s.Trace = trace
	fail := chance(o.seed, id, 1, o.fail+o.anomaly)
	slow := chance(o.seed, id, 2, o.slow)
	feedback := chance(o.seed, id, 3, o.feedback)
	s.Anomaly = fail || slow || feedback
	session := fmt.Sprintf("bench-%d-%d", o.seed, id)
	body := map[string]any{"session_id": session, "input": strings.Repeat(string('a'+rune(mix(id^uint64(o.seed))%26)), o.payload), "stream": o.stream}
	url := o.url
	if o.command == "replay" {
		caseID := fmt.Sprintf("case-%06d", id%uint64(o.cases))
		body = map[string]any{"id": caseID, "query": "find order details", "delay_ms": 200}
		if o.tool == "write" {
			body["delay_ms"] = 300
		}
		if o.drift {
			body["nonce"] = id
			body["timestamp"] = id + 17
			if id%2 == 1 {
				body["query"] = "retrieve order details"
			}
		}
		url = strings.TrimRight(url, "/") + "/tools/" + o.tool
	} else if fail || slow {
		delay := 0
		if slow {
			delay = 1200
		}
		body["tools"] = []any{map[string]any{"name": "read", "args": map[string]any{"id": session, "fail": fail, "delay_ms": delay}}}
	}
	raw, _ := json.Marshal(body)
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		s.Error = err.Error()
		return s
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("traceparent", fmt.Sprintf("00-%s-%016x-01", trace, mix(id+1)))
	if o.command == "replay" {
		req.Header.Set("X-Replay-Mode", o.mode)
		req.Header.Set("X-Recording-Set", o.set)
		req.Header.Set("X-Case-ID", fmt.Sprintf("case-%06d", id%uint64(o.cases)))
		req.Header.Set("X-Source-Trace", trace)
		req.Header.Set("X-Occurrence", "0")
	}
	start := time.Now()
	resp, err := c.Do(req)
	if err == nil {
		s.Status = resp.StatusCode
		s.Source = resp.Header.Get("X-Replay-Source")
		if s.Source == "mock_write" {
			s.Source = "write_mock"
		}
		if t := resp.Header.Get("X-Trace-ID"); t != "" {
			s.Trace = t
		}
		if o.stream && resp.StatusCode < 400 {
			reader := bufio.NewReader(resp.Body)
			for {
				line, e := reader.ReadString('\n')
				if strings.HasPrefix(line, "data:") {
					if s.TTFT < 0 {
						s.TTFT = float64(time.Since(start)) / float64(time.Millisecond)
					}
					if strings.TrimSpace(strings.TrimPrefix(line, "data:")) == "[DONE]" {
						break
					}
				}
				if e != nil {
					if e != io.EOF {
						err = e
					}
					break
				}
			}
			if s.TTFT < 0 && err == nil {
				err = fmt.Errorf("SSE ended without a data line")
			}
		} else {
			_, err = io.Copy(io.Discard, resp.Body)
		}
		resp.Body.Close()
		if s.Status >= 400 && err == nil {
			err = fmt.Errorf("HTTP %d", s.Status)
		}
	}
	s.Latency = float64(time.Since(start)) / float64(time.Millisecond)
	if feedback && err == nil {
		data, _ := json.Marshal(map[string]string{"trace_id": s.Trace, "session_id": session})
		base := strings.Split(o.url, "/v1/agent")[0]
		r, e := c.Post(base+"/v1/feedback", "application/json", bytes.NewReader(data))
		if e != nil {
			err = e
		} else {
			_, e = io.Copy(io.Discard, r.Body)
			r.Body.Close()
			if e != nil {
				err = e
			} else if r.StatusCode >= 400 {
				err = fmt.Errorf("feedback HTTP %d", r.StatusCode)
			}
		}
	}
	if err != nil {
		s.Error = err.Error()
	}
	return s
}
func quantiles(v []float64) map[string]float64 {
	if len(v) == 0 {
		return nil
	}
	sort.Float64s(v)
	sum := 0.
	for _, x := range v {
		sum += x
	}
	q := func(p float64) float64 { return v[int(math.Ceil(p*float64(len(v))))-1] }
	return map[string]float64{"p50": q(.5), "p95": q(.95), "p99": q(.99), "max": v[len(v)-1], "mean": sum / float64(len(v))}
}
func cpuSeconds() float64 {
	if runtime.GOOS == "linux" && runtime.GOARCH == "amd64" {
		// Linux amd64 exports utime/stime in USER_HZ (100 Hz), across all threads.
		raw, err := os.ReadFile("/proc/self/stat")
		if err != nil {
			panic(err)
		}
		fields := strings.Fields(string(raw)[strings.LastIndex(string(raw), ")")+1:])
		user, err := strconv.ParseFloat(fields[11], 64)
		if err != nil {
			panic(err)
		}
		system, err := strconv.ParseFloat(fields[12], 64)
		if err != nil {
			panic(err)
		}
		return (user + system) / 100
	}
	s := []metrics.Sample{{Name: "/cpu/classes/total:cpu-seconds"}, {Name: "/cpu/classes/idle:cpu-seconds"}}
	metrics.Read(s)
	return s[0].Value.Float64() - s[1].Value.Float64()
}
func phase(c *http.Client, o options, d time.Duration, runID string) ([]sample, int64, float64, int) {
	start := time.Now()
	end := start.Add(d)
	jobs := make(chan uint64, o.concurrency)
	slots := make(chan struct{}, o.concurrency)
	var wg sync.WaitGroup
	var next atomic.Uint64
	var dropped int64
	var mu sync.Mutex
	var rows []sample
	var peak atomic.Int64
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(time.Millisecond * 10)
		defer t.Stop()
		for {
			n := int64(runtime.NumGoroutine())
			if n > peak.Load() {
				peak.Store(n)
			}
			select {
			case <-done:
				return
			case <-t.C:
			}
		}
	}()
	for w := 0; w < o.concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				var id uint64
				if o.rate > 0 {
					v, ok := <-jobs
					if !ok {
						return
					}
					id = v
				} else {
					id = next.Add(1) - 1
					if o.command == "replay" {
						if id >= uint64(o.requests) {
							return
						}
					} else if !time.Now().Before(end) {
						return
					}
				}
				row := execute(c, o, id, runID)
				if o.rate > 0 {
					<-slots
				}
				mu.Lock()
				rows = append(rows, row)
				mu.Unlock()
			}
		}()
	}
	if o.rate > 0 {
		for id := uint64(0); ; id++ {
			jitter := float64(mix(uint64(o.seed)^id)>>11) / float64(uint64(1)<<53) * .1
			due := start.Add(time.Duration((float64(id) + jitter) / o.rate * float64(time.Second)))
			if !due.Before(end) {
				break
			}
			time.Sleep(time.Until(due))
			if !time.Now().Before(end) {
				dropped += int64(math.Ceil(d.Seconds()*o.rate)) - int64(id)
				break
			}
			select {
			case slots <- struct{}{}:
				jobs <- id
			default:
				dropped++
			}
		}
		close(jobs)
	}
	wg.Wait()
	close(done)
	return rows, dropped, time.Since(start).Seconds(), int(peak.Load())
}
func run(o options) map[string]any {
	tr := &http.Transport{MaxIdleConns: o.concurrency * 2, MaxIdleConnsPerHost: o.concurrency, MaxConnsPerHost: o.concurrency, IdleConnTimeout: 90 * time.Second}
	defer tr.CloseIdleConnections()
	c := &http.Client{Transport: tr, Timeout: 2 * time.Minute}
	runID := fmt.Sprintf("%016x", uint64(time.Now().UnixNano()))
	warmupErrors := 0
	if o.warmup > 0 {
		warm, _, _, _ := phase(c, o, o.warmup, "f"+runID[1:])
		for _, row := range warm {
			if row.Error != "" {
				warmupErrors++
			}
		}
	}
	cpu := cpuSeconds()
	rows, dropped, elapsed, peak := phase(c, o, o.duration, runID)
	codes := map[int]int{}
	tiers := map[string]int{}
	ids := map[string]bool{}
	var lat, ttft []float64
	var failures []sample
	errors := 0
	for _, s := range rows {
		codes[s.Status]++
		if s.Source != "" {
			tiers[s.Source]++
		}
		lat = append(lat, s.Latency)
		if s.TTFT >= 0 {
			ttft = append(ttft, s.TTFT)
		}
		if s.Anomaly {
			ids[s.Trace] = true
		}
		if s.Error != "" {
			errors++
			if len(failures) < 20 {
				failures = append(failures, s)
			}
		}
	}
	traces := make([]string, 0, len(ids))
	for id := range ids {
		traces = append(traces, id)
	}
	sort.Strings(traces)
	cpuUsed := cpuSeconds() - cpu
	cpuSource := "Go runtime active CPU estimate (local non-Linux-amd64 execution)"
	if runtime.GOOS == "linux" && runtime.GOARCH == "amd64" {
		cpuSource = "/proc/self/stat utime+stime, USER_HZ=100"
	}
	return map[string]any{"target_qps": o.rate, "achieved_qps": float64(len(rows)) / elapsed, "completed": len(rows), "errors": errors, "warmup_errors": warmupErrors, "status_codes": codes, "dropped_arrivals": dropped, "latency_ms": quantiles(lat), "ttft_ms": quantiles(ttft), "anomaly_trace_ids": traces, "elapsed_s": elapsed, "admission_window_s": o.duration.Seconds(), "cpu_seconds": cpuUsed, "cpu_capacity_fraction": cpuUsed / elapsed / float64(runtime.GOMAXPROCS(0)), "cpu_measurement": cpuSource, "max_goroutines": peak, "tiers": tiers, "error_samples": failures, "seed": o.seed, "concurrency": o.concurrency}
}
func main() {
	o, err := parse(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	result := run(o)
	var w io.Writer = os.Stdout
	if o.out != "" {
		f, e := os.Create(o.out)
		if e != nil {
			fmt.Fprintln(os.Stderr, e)
			os.Exit(1)
		}
		defer f.Close()
		w = f
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if err = enc.Encode(result); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if result["errors"].(int) > 0 || result["warmup_errors"].(int) > 0 {
		os.Exit(1)
	}
}
