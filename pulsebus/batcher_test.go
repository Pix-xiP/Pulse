package pulsebus

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/pix-xip/pulse/pulseproto"
)

var errSinkWrite = errors.New("sink write failed")

type failThenSucceedSink struct {
	mu    sync.Mutex
	calls int
	done  chan struct{}
}

func (s *failThenSucceedSink) WriteBatch(ctx context.Context, frames []pulseproto.Frame) error {
	s.mu.Lock()
	s.calls++
	calls := s.calls
	s.mu.Unlock()

	select {
	case s.done <- struct{}{}:
	default:
	}

	if calls == 1 {
		return errSinkWrite
	}

	return nil
}

func TestBoundedQueueDropsOldest(t *testing.T) {
	t.Parallel()

	queue := newBoundedQueue(2*pulseproto.HeaderSize,
		func(frame pulseproto.Frame) int { return pulseproto.HeaderSize + len(frame.Payload) },
		func(pulseproto.Frame) uint64 { return 1 },
	)

	if dropped := queue.push(pulseproto.Frame{TimeNS: 1}); dropped != 0 {
		t.Fatalf("first push dropped %d frames", dropped)
	}

	if dropped := queue.push(pulseproto.Frame{TimeNS: 2}); dropped != 0 {
		t.Fatalf("second push dropped %d frames", dropped)
	}

	if dropped := queue.push(pulseproto.Frame{TimeNS: 3}); dropped != 1 {
		t.Fatalf("third push dropped %d frames, want 1", dropped)
	}

	first, ok := queue.pop()
	if !ok || first.TimeNS != 2 {
		t.Fatalf("first queued frame = %+v, %t; want timestamp 2", first, ok)
	}

	second, ok := queue.pop()
	if !ok || second.TimeNS != 3 {
		t.Fatalf("second queued frame = %+v, %t; want timestamp 3", second, ok)
	}

	if dropped := queue.push(pulseproto.Frame{Payload: make([]byte, pulseproto.HeaderSize+1)}); dropped != 1 {
		t.Fatalf("oversized push dropped %d frames, want 1", dropped)
	}
}

func TestBatcherRecordsOverloadDrops(t *testing.T) {
	t.Parallel()

	metrics := Metrics{}
	batcher := newBatcher(Config{
		IngressQueueBytes: 2 * pulseproto.HeaderSize,
		SinkQueueBytes:    pulseproto.HeaderSize,
	}, &metrics)
	ctx := context.Background()

	batcher.add(ctx, pulseproto.Frame{TimeNS: 1})
	batcher.add(ctx, pulseproto.Frame{TimeNS: 2})
	batcher.add(ctx, pulseproto.Frame{TimeNS: 3})

	if got := metrics.Snapshot().EventsDroppedOverload; got != 1 {
		t.Fatalf("overload drop metric = %d, want 1", got)
	}
}

func TestBatcherRecordsSinkFailures(t *testing.T) {
	t.Parallel()

	sink := &failThenSucceedSink{done: make(chan struct{}, 2)}
	metrics := Metrics{}
	batcher := newBatcher(Config{
		FlushInterval:     time.Hour,
		FlushEvents:       1,
		IngressQueueBytes: 2 * pulseproto.HeaderSize,
		SinkQueueBytes:    2 * pulseproto.HeaderSize,
		Sink:              sink,
	}, &metrics)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go batcher.run(ctx)
	batcher.add(ctx, pulseproto.Frame{TimeNS: 1})

	select {
	case <-sink.done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for failed sink write")
	}

	first := metrics.Snapshot()
	if first.SinkWriteErrors != 1 || first.EventsDroppedSink != 1 || first.BatchFlushes != 0 {
		t.Fatalf("metrics after failed write = %+v", first)
	}

	batcher.add(ctx, pulseproto.Frame{TimeNS: 2})
	select {
	case <-sink.done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for successful sink write")
	}

	second := metrics.Snapshot()
	if second.SinkWriteErrors != 1 || second.EventsDroppedSink != 1 || second.BatchFlushes != 1 {
		t.Fatalf("metrics after successful write = %+v", second)
	}
}

func TestCompactReadBuffer(t *testing.T) {
	t.Parallel()

	buf := make([]byte, 0, 16)
	buf = append(buf, "completepartial"...)
	capacity := cap(buf)

	buf = compactReadBuffer(buf, len("complete"))
	if got := string(buf); got != "partial" {
		t.Fatalf("remaining buffer = %q, want %q", got, "partial")
	}

	if cap(buf) != capacity {
		t.Fatalf("buffer capacity = %d, want %d", cap(buf), capacity)
	}

	buf = compactReadBuffer(buf, len(buf))
	if len(buf) != 0 {
		t.Fatalf("buffer length = %d, want 0", len(buf))
	}

	if cap(buf) != capacity {
		t.Fatalf("empty buffer capacity = %d, want %d", cap(buf), capacity)
	}
}
