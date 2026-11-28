package collector

import (
	"bufio"
	"container/list"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

const (
	walHeaderBytes   = 12 // 3 * uint32: keyLen, traceparentLen, valueLen
	maxSegmentBytes  = 1 << 20
)

type WALStats struct {
	Bytes         int64
	DroppedHigh   int64
	DroppedNormal int64
	Replayed      int64
}

type segmentMeta struct {
	name  string
	size  int64
	count int
}

// WAL is a crash-safe, capacity-bounded, length-prefixed binary ring log that
// buffers unsent Kafka batches on disk and prioritizes high-priority recovery.
type WAL struct {
	mu          sync.Mutex
	replayMu    sync.Mutex
	dir         string
	maxBytes    int64
	highReserve int64
	normalBytes int64
	sequence    int64
	stats       WALStats
	high        list.List
	normal      list.List
	replaying   *list.Element
}

// OpenWAL opens dir and recovers completed segments in sequence order.
func OpenWAL(dir string, maxBytes, highReserve int64) (*WAL, error) {
	if maxBytes <= 0 || highReserve < 0 || highReserve > maxBytes {
		return nil, errors.New("invalid WAL capacity or reserve")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	w := &WAL{dir: dir, maxBytes: maxBytes, highReserve: highReserve}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".wal") {
			continue
		}
		var seq int64
		var priority, count int
		if _, err := fmt.Sscanf(entry.Name(), "%d-%d-%d.wal", &seq, &priority, &count); err != nil {
			return nil, fmt.Errorf("parse WAL segment %q: %w", entry.Name(), err)
		}
		info, err := entry.Info()
		if err != nil {
			return nil, err
		}
		w.sequence = seq
		meta := segmentMeta{name: entry.Name(), size: info.Size(), count: count}
		w.queue(priority == 1).PushBack(meta)
		w.stats.Bytes += meta.size
		if priority == 0 {
			w.normalBytes += meta.size
		}
	}

	// Clean any uncommitted temp file left by a prior crash.
	if err := os.Remove(filepath.Join(dir, "writing.tmp")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return w, nil
}

func (w *WAL) queue(high bool) *list.List {
	if high {
		return &w.high
	}
	return &w.normal
}

func (w *WAL) Stats() WALStats {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stats
}

func frameSize(r Record) int64 {
	return int64(walHeaderBytes + len(r.Key) + len(r.Traceparent) + len(r.Value))
}

// Append writes records into atomic framed segments. High-priority batches may
// evict queued normal segments to preserve exception durability.
func (w *WAL) Append(records []Record, high bool) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	var pending []Record
	var pendingBytes int64
	dropped := 0

	fits := func(add int64) bool {
		return w.stats.Bytes+add <= w.maxBytes && (high || w.normalBytes+add <= w.maxBytes-w.highReserve)
	}
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		err := w.writeSegment(pending, pendingBytes, high)
		pending = nil
		pendingBytes = 0
		return err
	}

	for _, rec := range records {
		size := frameSize(rec)
		if pendingBytes+size > maxSegmentBytes || !fits(pendingBytes+size) {
			if err := flush(); err != nil {
				return dropped, err
			}
		}
		if high && size <= w.maxBytes {
			for !fits(size) {
				victim := w.normal.Front()
				if victim != nil && victim == w.replaying {
					victim = victim.Next()
				}
				if victim == nil {
					break
				}
				meta := victim.Value.(segmentMeta)
				if err := w.remove(&w.normal, victim); err != nil {
					return dropped, err
				}
				w.stats.DroppedNormal += int64(meta.count)
			}
		}
		if !fits(size) {
			dropped++
			if high {
				w.stats.DroppedHigh++
			} else {
				w.stats.DroppedNormal++
			}
			continue
		}
		pending = append(pending, rec)
		pendingBytes += size
	}
	return dropped, flush()
}

func (w *WAL) writeSegment(records []Record, totalBytes int64, high bool) error {
	w.sequence++
	priority := 0
	if high {
		priority = 1
	}
	name := fmt.Sprintf("%020d-%d-%d.wal", w.sequence, priority, len(records))
	tmp := filepath.Join(w.dir, "writing.tmp")

	file, err := os.Create(tmp)
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(file, 32<<10)
	var hdr [walHeaderBytes]byte
	for _, rec := range records {
		binary.BigEndian.PutUint32(hdr[0:4], uint32(len(rec.Key)))
		binary.BigEndian.PutUint32(hdr[4:8], uint32(len(rec.Traceparent)))
		binary.BigEndian.PutUint32(hdr[8:12], uint32(len(rec.Value)))
		if _, err = bw.Write(hdr[:]); err != nil {
			break
		}
		if _, err = bw.Write(rec.Key); err != nil {
			break
		}
		if _, err = bw.Write(rec.Traceparent); err != nil {
			break
		}
		if _, err = bw.Write(rec.Value); err != nil {
			break
		}
	}
	if err == nil {
		err = bw.Flush()
	}
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err := os.Rename(tmp, filepath.Join(w.dir, name)); err != nil {
		return err
	}

	w.queue(high).PushBack(segmentMeta{name: name, size: totalBytes, count: len(records)})
	w.stats.Bytes += totalBytes
	if !high {
		w.normalBytes += totalBytes
	}
	return nil
}

func (w *WAL) remove(q *list.List, elem *list.Element) error {
	meta := elem.Value.(segmentMeta)
	if err := os.Remove(filepath.Join(w.dir, meta.name)); err != nil {
		return err
	}
	q.Remove(elem)
	w.stats.Bytes -= meta.size
	if q == &w.normal {
		w.normalBytes -= meta.size
	}
	return nil
}

// Replay streams buffered segments back to sink, prioritizing high-priority segments.
func (w *WAL) Replay(ctx context.Context, sink Sink) error {
	w.replayMu.Lock()
	defer w.replayMu.Unlock()

	for ctx.Err() == nil {
		w.mu.Lock()
		high := w.high.Len() > 0
		q := w.queue(high)
		elem := q.Front()
		w.replaying = elem
		w.mu.Unlock()
		if elem == nil {
			return nil
		}

		sent, err := w.replaySegment(ctx, elem.Value.(segmentMeta), sink)

		w.mu.Lock()
		w.replaying = nil
		if err == nil {
			if rmErr := w.remove(q, elem); rmErr != nil {
				err = rmErr
			} else {
				w.stats.Replayed += int64(sent)
			}
		}
		w.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (w *WAL) replaySegment(ctx context.Context, meta segmentMeta, sink Sink) (int, error) {
	file, err := os.Open(filepath.Join(w.dir, meta.name))
	if err != nil {
		return 0, err
	}
	defer file.Close()

	br := bufio.NewReaderSize(file, 32<<10)
	var batch []Record
	sent := 0

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		errs := sink.Write(ctx, batch)
		var retryErr error
		for i := range batch {
			if len(errs) == 0 || errs[i] == nil {
				sent++
			} else if !permanentRecordError(errs[i]) {
				retryErr = errs[i]
			}
		}
		batch = batch[:0]
		return retryErr
	}

	var hdr [walHeaderBytes]byte
	for {
		if err := ctx.Err(); err != nil {
			return sent, err
		}
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return sent, err
		}
		keyLen := binary.BigEndian.Uint32(hdr[0:4])
		tpLen := binary.BigEndian.Uint32(hdr[4:8])
		valLen := binary.BigEndian.Uint32(hdr[8:12])
		total := uint64(keyLen) + uint64(tpLen) + uint64(valLen)
		if total > maxRecordBytes+64<<10 {
			return sent, fmt.Errorf("corrupt WAL frame size %d in %s", total, meta.name)
		}

		buf := make([]byte, total)
		if _, err := io.ReadFull(br, buf); err != nil {
			return sent, err
		}
		batch = append(batch, Record{
			Key:         buf[:keyLen],
			Traceparent: buf[keyLen : keyLen+tpLen],
			Value:       buf[keyLen+tpLen:],
		})
		if len(batch) == 64 {
			if err := flush(); err != nil {
				return sent, err
			}
		}
	}
	return sent, flush()
}
