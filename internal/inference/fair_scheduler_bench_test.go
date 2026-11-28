package inference

import "testing"

var benchmarkLane int

func BenchmarkFairSlotSchedulerChoose(b *testing.B) {
	s := NewFairSlotScheduler(DefaultSlotConfig())
	lane := 0
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lane = s.Choose(true, true, 45, 5)
		s.RecordGrant(lane, true)
	}
	benchmarkLane = lane
}
