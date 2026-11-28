package proxy

import (
	"context"
	"encoding/json"
	"testing"
)

type countingObjectStore struct {
	objectStore
	gets map[string]int
}

func (s *countingObjectStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.gets[key]++
	return s.objectStore.Get(ctx, key)
}

func TestSealedReplayCaches(t *testing.T) {
	svc, in := replayFixture(t)
	store := &countingObjectStore{objectStore: svc.objects, gets: map[string]int{}}
	svc.objects = store
	for i := 0; i < 3; i++ {
		for _, tc := range []struct{ args, source string }{
			{`{"id":"42","query":"red shoes"}`, "L1"},
			{`{"id":"42","query":"blue shoes"}`, "L2"},
			{`{"query":"red shoes"}`, "L2"},
		} {
			in.Mode, in.Tool, in.Args = "replay", "read", json.RawMessage(tc.args)
			resp, err := svc.Call(context.Background(), in, nil)
			if err != nil || resp.Source != tc.source {
				t.Fatalf("source=%s err=%v", resp.Source, err)
			}
		}
	}
	if len(store.gets) != 3 {
		t.Fatalf("expected manifest, index and response reads, got %v", store.gets)
	}
	for key, count := range store.gets {
		if count != 1 {
			t.Errorf("%s read %d times", key, count)
		}
	}
	previous := svc.recent.Load()
	ctx := context.Background()
	if err := svc.Seal(ctx, "empty-other-set"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.loadManifest(ctx, "empty-other-set"); err != nil {
		t.Fatal(err)
	}
	if current := svc.recent.Load(); current == previous || current.set != "empty-other-set" || len(current.index) != 0 {
		t.Fatalf("set cache was not replaced: %v", current)
	}
	in.Args = json.RawMessage(`{"id":"42","query":"red shoes"}`)
	if resp, err := svc.Call(ctx, in, nil); err != nil || resp.Source != "L1" {
		t.Fatalf("reloaded source=%s err=%v", resp.Source, err)
	}
	for key, count := range store.gets {
		if key != setRoot("empty-other-set")+"index" && count != 2 {
			t.Errorf("%s read %d times after switching back", key, count)
		}
	}
}
