package collector

import "sync/atomic"

type ringSlot struct {
	seq   atomic.Uint64
	value *Capture
}

// ringBuffer uses Vyukov's bounded MPMC sequence-number algorithm.
// A slot's sequence publishes its value and marks it reusable after a pop.
type ringBuffer struct {
	head  atomic.Uint64
	_     [56]byte
	tail  atomic.Uint64
	_     [56]byte
	slots []ringSlot
	mask  uint64
}

func newRingBuffer(size uint64) *ringBuffer {
	n := uint64(2)
	for n < size {
		n <<= 1
	}
	r := &ringBuffer{slots: make([]ringSlot, n), mask: n - 1}
	for i := range r.slots {
		r.slots[i].seq.Store(uint64(i))
	}
	return r
}

func (r *ringBuffer) Offer(v *Capture) bool {
	for {
		pos := r.tail.Load()
		slot := &r.slots[pos&r.mask]
		diff := int64(slot.seq.Load()) - int64(pos)
		if diff < 0 {
			return false
		}
		if diff == 0 && r.tail.CompareAndSwap(pos, pos+1) {
			slot.value = v
			slot.seq.Store(pos + 1)
			return true
		}
	}
}

func (r *ringBuffer) Pop() *Capture {
	for {
		pos := r.head.Load()
		slot := &r.slots[pos&r.mask]
		diff := int64(slot.seq.Load()) - int64(pos+1)
		if diff < 0 {
			return nil
		}
		if diff == 0 && r.head.CompareAndSwap(pos, pos+1) {
			v := slot.value
			slot.value = nil
			slot.seq.Store(pos + r.mask + 1)
			return v
		}
	}
}
