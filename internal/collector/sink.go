package collector

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/bus"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const TraceTopic = "prod.traces"

func permanentRecordError(err error) bool {
	return errors.Is(err, kerr.MessageTooLarge) ||
		errors.Is(err, kerr.RecordListTooLarge) ||
		errors.Is(err, kerr.InvalidRecord)
}

// KafkaSink publishes trace batches with acks=1, LZ4 compression, and 20ms linger.
type KafkaSink struct {
	client *kgo.Client
	mu     sync.RWMutex
}

func OpenKafkaSink(brokers []string) (*KafkaSink, error) {
	client, err := bus.Producer(
		brokers,
		kgo.DisableIdempotentWrite(),
		kgo.RequiredAcks(kgo.LeaderAck()),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.ProducerLinger(20*time.Millisecond),
		kgo.RecordDeliveryTimeout(2*time.Second),
		kgo.ProduceRequestTimeout(time.Second),
	)
	if err != nil {
		return nil, err
	}
	return &KafkaSink{client: client}, nil
}

func (s *KafkaSink) Close() { s.client.Close() }

func (s *KafkaSink) Write(ctx context.Context, records []Record) []error {
	s.mu.RLock()
	errs := s.produce(ctx, records)
	s.mu.RUnlock()

	if !slices.ContainsFunc(errs, permanentRecordError) {
		return errs
	}
	// Kafka rejects an entire partition batch when a single record exceeds broker limits;
	// retry rejected items individually so valid neighbors still commit.
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, err := range errs {
		if permanentRecordError(err) {
			errs[i] = s.produce(ctx, records[i:i+1])[0]
		}
	}
	return errs
}

func (s *KafkaSink) produce(ctx context.Context, records []Record) []error {
	errs := make([]error, len(records))
	var wg sync.WaitGroup
	wg.Add(len(records))
	for i, rec := range records {
		kr := &kgo.Record{Topic: TraceTopic, Key: rec.Key, Value: rec.Value}
		if len(rec.Traceparent) > 0 {
			kr.Headers = []kgo.RecordHeader{{Key: "traceparent", Value: rec.Traceparent}}
		}
		s.client.Produce(ctx, kr, func(_ *kgo.Record, err error) {
			errs[i] = err
			wg.Done()
		})
	}
	wg.Wait()
	return errs
}
