package collector

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func TestRingBufferNoSpuriousDropsUnderContention(t *testing.T) {
	const total = 4096
	r := newRingBuffer(total)
	items := make([]Capture, total)
	start := make(chan struct{})
	var wg sync.WaitGroup
	var drops atomic.Int64
	for worker := 0; worker < 64; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-start
			for i := worker; i < total; i += 64 {
				if !r.Offer(&items[i]) {
					drops.Add(1)
				}
			}
		}(worker)
	}
	close(start)
	wg.Wait()
	if n := drops.Load(); n != 0 {
		t.Fatalf("spurious drops: %d", n)
	}
	if r.Offer(&Capture{}) {
		t.Fatal("accepted item beyond capacity")
	}
	seen := make(map[*Capture]bool, total)
	for i := 0; i < total; i++ {
		v := r.Pop()
		if v == nil || seen[v] {
			t.Fatalf("missing or duplicate item at %d", i)
		}
		seen[v] = true
	}
	for i := range items {
		if !seen[&items[i]] {
			t.Fatalf("item %d missing", i)
		}
	}
	if r.Pop() != nil {
		t.Fatal("nonempty after drain")
	}
}

func TestRingBufferMPMC(t *testing.T) {
	const total = 32768
	r := newRingBuffer(256)
	items := make([]Capture, total)
	seen := make([]atomic.Int32, total)
	for i := range items {
		items[i].charged = int64(i)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	var consumed atomic.Int64
	for worker := 0; worker < 32; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-start
			for i := worker; i < total; i += 32 {
				for !r.Offer(&items[i]) {
					runtime.Gosched()
				}
			}
		}(worker)
	}
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for consumed.Load() < total {
				if v := r.Pop(); v != nil {
					seen[v.charged].Add(1)
					consumed.Add(1)
				} else {
					runtime.Gosched()
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	for i := range seen {
		if n := seen[i].Load(); n != 1 {
			t.Fatalf("item %d consumed %d times", i, n)
		}
	}
	if r.Pop() != nil {
		t.Fatal("nonempty after drain")
	}
}
