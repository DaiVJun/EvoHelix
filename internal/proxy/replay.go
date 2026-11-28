// Package proxy implements a deterministic HTTP record-and-replay proxy with
// three-tier matching (L1 exact, L2 business-key + similarity, L3 read/write split).
package proxy

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/storage"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

const sealLockNamespace = 171902

// Invocation represents one logical tool call routed through the proxy.
type Invocation struct {
	Mode               string
	Set                string
	Case               string
	Source             string
	Execution          string
	Tool               string
	Occurrence         int
	BusinessOccurrence *int
	Args               json.RawMessage
}

// Response is the recorded or replayed HTTP tool response.
type Response struct {
	Status   int               `json:"status"`
	Body     json.RawMessage   `json:"body"`
	Metadata map[string]string `json:"metadata,omitempty"`
	Source   string            `json:"source,omitempty"`
}

// Downstream calls the live tool backend when recording or executing an L3 read fallback.
type Downstream func(context.Context, Invocation) (Response, error)

type objectStore interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Create(ctx context.Context, key string, body []byte) error
	List(ctx context.Context, prefix string) ([]string, error)
}

// SetLocker serializes Seal (exclusive) against concurrent Record calls (shared).
type SetLocker interface {
	WithLock(ctx context.Context, set string, exclusive bool, op func() error) error
}

type pgSetLocker struct {
	db *pgxpool.Pool
}

// NewPGSetLocker coordinates recording and sealing across proxy replicas via PG advisory locks.
func NewPGSetLocker(db *pgxpool.Pool) SetLocker {
	return pgSetLocker{db: db}
}

func (l pgSetLocker) WithLock(ctx context.Context, set string, exclusive bool, op func() error) error {
	return pgx.BeginFunc(ctx, l.db, func(tx pgx.Tx) error {
		query := "SELECT pg_advisory_xact_lock_shared($1, hashtext($2))"
		if exclusive {
			query = "SELECT pg_advisory_xact_lock($1, hashtext($2))"
		}
		if _, err := tx.Exec(ctx, query, sealLockNamespace, set); err != nil {
			return err
		}
		return op()
	})
}

type noopLocker struct{}

func (noopLocker) WithLock(_ context.Context, _ string, _ bool, op func() error) error { return op() }

type recordedEntry struct {
	Case       string          `json:"case"`
	Tool       string          `json:"tool"`
	Exact      string          `json:"exact"`
	Semantic   string          `json:"semantic,omitempty"`
	Tokens     []string        `json:"tokens,omitempty"`
	Source     string          `json:"source,omitempty"`
	Object     string          `json:"object"`
	Occurrence int             `json:"occurrence"`
	Args       json.RawMessage `json:"args"`
}

type manifest map[string]string // case ID -> immutable case index object key

type cachedManifest struct {
	set       string
	index     manifest
	entries   sync.Map
	responses sync.Map
}

// Service coordinates recording, sealing, and L1/L2/L3 replay resolution.
type Service struct {
	policies  *PolicyRegistry
	objects   objectStore
	cache     *redis.Client
	locker    SetLocker
	recent    atomic.Pointer[cachedManifest]
	requests  *prometheus.CounterVec
	latencyMS *prometheus.HistogramVec
}

// NewService constructs a replay proxy Service from explicit dependencies.
func NewService(objects objectStore, cache *redis.Client, locker SetLocker, policies *PolicyRegistry) *Service {
	if locker == nil {
		locker = noopLocker{}
	}
	if policies == nil {
		policies = DefaultPolicies()
	}
	return &Service{
		requests:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "evohelix_proxy_requests_total", Help: "Proxy calls by mode and resolved tier."}, []string{"mode", "tier"}),
		latencyMS: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "evohelix_proxy_latency_ms", Help: "Proxy call latency in milliseconds.", Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000}}, []string{"mode", "tier"}),
		policies:  policies,
		objects:   objects,
		cache:     cache,
		locker:    locker,
	}
}

func (s *Service) RegisterMetrics(reg prometheus.Registerer) {
	reg.MustRegister(s.requests, s.latencyMS)
}

func (s *Service) Policies() *PolicyRegistry { return s.policies }

func segment(v string) string { return base64.RawURLEncoding.EncodeToString([]byte(v)) }
func setRoot(set string) string {
	return "recordings/" + segment(set) + "/"
}

func (s *Service) readCached(ctx context.Context, key string) ([]byte, error) {
	redisKey := "evo:record:" + key
	if s.cache != nil {
		if b, err := s.cache.Get(ctx, redisKey).Bytes(); err == nil {
			return b, nil
		}
	}
	b, err := s.objects.Get(ctx, key)
	if err == nil && s.cache != nil {
		_ = s.cache.Set(ctx, redisKey, b, time.Hour).Err()
	}
	return b, err
}

func (s *Service) loadManifest(ctx context.Context, set string) (manifest, error) {
	if cur := s.recent.Load(); cur != nil && cur.set == set {
		return cur.index, nil
	}
	raw, err := s.readCached(ctx, setRoot(set)+"index")
	if err != nil {
		return nil, err
	}
	var idx manifest
	if err := json.Unmarshal(raw, &idx); err != nil {
		return nil, err
	}
	s.recent.Store(&cachedManifest{set: set, index: idx})
	return idx, nil
}

func (s *Service) loadCaseEntries(ctx context.Context, key string) ([]recordedEntry, error) {
	return s.loadSealedCaseEntries(ctx, key, nil)
}

func (s *Service) loadSealedCaseEntries(ctx context.Context, key string, sealed *cachedManifest) ([]recordedEntry, error) {
	if key == "" {
		return nil, nil
	}
	if sealed != nil {
		if cached, ok := sealed.entries.Load(key); ok {
			return cached.([]recordedEntry), nil
		}
	}
	raw, err := s.readCached(ctx, key)
	if err != nil {
		return nil, err
	}
	var rows []recordedEntry
	if err := json.Unmarshal(raw, &rows); err != nil {
		return nil, err
	}
	if sealed != nil {
		sealed.entries.Store(key, rows)
	}
	return rows, nil
}

func (s *Service) loadResponse(ctx context.Context, objectKey, source string, sealed *cachedManifest) (Response, error) {
	if sealed != nil {
		if cached, ok := sealed.responses.Load(objectKey); ok {
			resp := cached.(Response)
			resp.Source = source
			return resp, nil
		}
	}
	raw, err := s.readCached(ctx, objectKey)
	if err != nil {
		return Response{}, err
	}
	var resp Response
	if err := json.Unmarshal(raw, &resp); err != nil {
		return Response{}, err
	}
	if sealed != nil {
		sealed.responses.Store(objectKey, resp)
	}
	resp.Source = source
	return resp, nil
}

func (s *Service) storeEntry(ctx context.Context, prefix string, row recordedEntry, resp Response) (Response, error) {
	row.Object = "recording-objects/" + uuid.NewString()
	respBytes, err := json.Marshal(resp)
	if err != nil {
		return Response{}, err
	}
	if err := s.objects.Create(ctx, row.Object, respBytes); err != nil {
		return Response{}, err
	}

	rowBytes, err := json.Marshal(row)
	if err != nil {
		return Response{}, err
	}
	entryKey := prefix + segment(row.Case) + "/" + row.Tool + "/" + row.Exact + "/" + strconv.Itoa(row.Occurrence)
	if err := s.objects.Create(ctx, entryKey, rowBytes); errors.Is(err, storage.ErrExists) {
		existing, getErr := s.objects.Get(ctx, entryKey)
		if getErr != nil {
			return Response{}, getErr
		}
		if unmarshalErr := json.Unmarshal(existing, &row); unmarshalErr != nil {
			return Response{}, unmarshalErr
		}
		return s.loadResponse(ctx, row.Object, resp.Source, nil)
	} else if err != nil {
		return Response{}, err
	}
	return resp, nil
}

// Call executes one tool invocation in "record" or "replay" mode.
func (s *Service) Call(ctx context.Context, in Invocation, live Downstream) (resp Response, err error) {
	start := time.Now()
	tier := "error"
	defer func() {
		if err != nil {
			tier = "error"
		}
		s.requests.WithLabelValues(in.Mode, tier).Inc()
		s.latencyMS.WithLabelValues(in.Mode, tier).Observe(float64(time.Since(start)) / float64(time.Millisecond))
	}()
	exact, semantic, tokens, err := s.policies.Fingerprint(in.Tool, in.Args)
	if err != nil {
		return Response{}, err
	}
	if in.Set == "" || in.Case == "" || in.Occurrence < 0 {
		return Response{}, errors.New("recording set, case ID, and nonnegative occurrence required")
	}

	row := recordedEntry{
		Case:       in.Case,
		Tool:       in.Tool,
		Exact:      exact,
		Semantic:   semantic,
		Tokens:     tokens,
		Occurrence: in.Occurrence,
		Source:     in.Source,
		Args:       in.Args,
	}

	switch in.Mode {
	case "record":
		tier = "record"
		return s.record(ctx, in, row, live)
	case "replay":
		return s.replay(ctx, in, row, live, &tier)
	default:
		return Response{}, fmt.Errorf("unknown replay mode %q", in.Mode)
	}
}

func (s *Service) record(ctx context.Context, in Invocation, row recordedEntry, live Downstream) (Response, error) {
	var out Response
	err := s.locker.WithLock(ctx, in.Set, false, func() error {
		if _, err := s.objects.Get(ctx, setRoot(in.Set)+"index"); err == nil {
			return storage.ErrExists
		} else if !errors.Is(err, storage.ErrNotFound) {
			return err
		}
		resp, err := live(ctx, in)
		if err != nil {
			return err
		}
		resp.Source = "record"
		out, err = s.storeEntry(ctx, setRoot(in.Set)+"draft/", row, resp)
		return err
	})
	return out, err
}

func (s *Service) replay(ctx context.Context, in Invocation, row recordedEntry, live Downstream, tier *string) (Response, error) {
	idx, err := s.loadManifest(ctx, in.Set)
	if err != nil {
		return Response{}, err
	}
	var sealed *cachedManifest
	if cur := s.recent.Load(); cur != nil && cur.set == in.Set {
		sealed = cur
	}
	entries, err := s.loadSealedCaseEntries(ctx, idx[in.Case], sealed)
	if err != nil {
		return Response{}, err
	}

	policy, _ := s.policies.Get(in.Tool)
	bizOccurrence := in.Occurrence
	if in.BusinessOccurrence != nil {
		bizOccurrence = *in.BusinessOccurrence
	}

	// Tier 1 (L1): normalized exact parameter match.
	for _, e := range entries {
		if e.Tool == in.Tool && e.Exact == row.Exact && e.Occurrence == in.Occurrence {
			*tier = "L1"
			return s.loadResponse(ctx, e.Object, "L1", sealed)
		}
	}

	// Tier 2 (L2): structured business-key match, then lightweight Jaccard similarity fallback.
	if policy.ReadOnly {
		if obj := matchBusinessKey(entries, in.Tool, row.Semantic, bizOccurrence); obj != "" {
			*tier = "L2_biz"
			return s.loadResponse(ctx, obj, "L2", sealed)
		}
		if obj := matchSimilarity(entries, in.Tool, row.Tokens, bizOccurrence, policy.minSimilarity()); obj != "" {
			*tier = "L2_sim"
			return s.loadResponse(ctx, obj, "L2", sealed)
		}
	}

	// Tier 3 (L3): read/write split degradation.
	if !policy.ReadOnly {
		*tier = "L3_write_mock"
		return policy.safeMockResponse(), nil
	}
	*tier = "L3_live_read"
	return s.liveReadWithBackfill(ctx, in, row, live)
}

func matchBusinessKey(entries []recordedEntry, tool, semantic string, bizOccurrence int) string {
	if semantic == "" {
		return ""
	}
	var family, matchedObj string
	for _, e := range entries {
		if e.Tool != tool || e.Semantic != semantic {
			continue
		}
		if family != "" && family != e.Exact {
			return "" // Ambiguous across distinct recorded parameter families.
		}
		family = e.Exact
		if e.Occurrence == bizOccurrence {
			matchedObj = e.Object
		}
	}
	return matchedObj
}

func matchSimilarity(entries []recordedEntry, tool string, queryTokens []string, occurrence int, minScore float64) string {
	if len(queryTokens) == 0 {
		return ""
	}
	bestScore := 0.0
	bestObj := ""
	for _, e := range entries {
		if e.Tool != tool || len(e.Tokens) == 0 {
			continue
		}
		score := jaccardSimilarity(queryTokens, e.Tokens)
		if score < minScore {
			continue
		}
		if score > bestScore || (score == bestScore && e.Occurrence == occurrence) {
			bestScore = score
			bestObj = e.Object
		}
	}
	return bestObj
}

func (s *Service) liveReadWithBackfill(ctx context.Context, in Invocation, row recordedEntry, live Downstream) (Response, error) {
	prefix := setRoot(in.Set) + "live-cache/"
	entryKey := prefix + segment(in.Case) + "/" + in.Tool + "/" + row.Exact + "/" + strconv.Itoa(in.Occurrence)
	if existing, err := s.readCached(ctx, entryKey); err == nil {
		var cached recordedEntry
		if err := json.Unmarshal(existing, &cached); err != nil {
			return Response{}, err
		}
		return s.loadResponse(ctx, cached.Object, "live_read", nil)
	} else if !errors.Is(err, storage.ErrNotFound) {
		return Response{}, err
	}

	resp, err := live(ctx, in)
	if err != nil {
		return Response{}, err
	}
	resp.Source = "live_read"
	return s.storeEntry(ctx, prefix, row, resp)
}

// Seal freezes all draft recordings for set into an immutable per-case manifest.
func (s *Service) Seal(ctx context.Context, set string) error {
	return s.locker.WithLock(ctx, set, true, func() error {
		keys, err := s.objects.List(ctx, setRoot(set)+"draft/")
		if err != nil {
			return err
		}
		byCase := make(map[string][]recordedEntry)
		for _, k := range keys {
			raw, err := s.objects.Get(ctx, k)
			if err != nil {
				return err
			}
			var row recordedEntry
			if err := json.Unmarshal(raw, &row); err != nil {
				return err
			}
			byCase[row.Case] = append(byCase[row.Case], row)
		}

		idx := make(manifest, len(byCase))
		for caseID, rows := range byCase {
			sort.Slice(rows, func(i, j int) bool {
				a, b := rows[i], rows[j]
				if a.Tool != b.Tool {
					return a.Tool < b.Tool
				}
				if a.Exact != b.Exact {
					return a.Exact < b.Exact
				}
				return a.Occurrence < b.Occurrence
			})
			key := "recording-indexes/" + uuid.NewString()
			data, err := json.Marshal(rows)
			if err != nil {
				return err
			}
			if err := s.objects.Create(ctx, key, data); err != nil {
				return err
			}
			idx[caseID] = key
		}

		manifestBytes, err := json.Marshal(idx)
		if err != nil {
			return err
		}
		return s.objects.Create(ctx, setRoot(set)+"index", manifestBytes)
	})
}
