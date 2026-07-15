package pulsebus

import (
	"context"
	"sync"
	"time"

	"github.com/pix-xip/pulse/pulseproto"
)

type Sink interface {
	// WriteBatch is the low-level collector output hook.
	// Implement this when you want complete control over how frames are persisted or forwarded.
	WriteBatch(ctx context.Context, frames []pulseproto.Frame) error
}

type CountingSink struct{}

func (s *CountingSink) WriteBatch(ctx context.Context, frames []pulseproto.Frame) error { return nil }

type batcher struct {
	cfg     Config
	metrics *Metrics
	sink    Sink

	ingress *boundedQueue[pulseproto.Frame]
	pending *boundedQueue[queuedBatch]
}

type queuedBatch struct {
	frames []pulseproto.Frame
	bytes  int
}

type boundedQueue[T any] struct {
	mu        sync.Mutex
	items     []T
	head      int
	count     int
	bytes     int
	limit     int
	size      func(T) int
	dropCount func(T) uint64
	notify    chan struct{}
}

func newBoundedQueue[T any](limit int, size func(T) int, dropCount func(T) uint64) *boundedQueue[T] {
	return &boundedQueue[T]{
		limit:     limit,
		size:      size,
		dropCount: dropCount,
		notify:    make(chan struct{}, 1),
	}
}

// push adds item without blocking. It evicts the oldest items until the new
// item fits and returns the number of events discarded.
func (q *boundedQueue[T]) push(item T) uint64 {
	itemBytes := q.size(item)
	if itemBytes > q.limit {
		return q.dropCount(item)
	}

	q.mu.Lock()

	dropped := uint64(0)
	for q.count > 0 && q.bytes+itemBytes > q.limit {
		dropped += q.removeOldest()
	}

	q.ensureCapacity()
	index := (q.head + q.count) % len(q.items)
	q.items[index] = item
	q.count++
	q.bytes += itemBytes
	q.mu.Unlock()

	select {
	case q.notify <- struct{}{}:
	default:
	}

	return dropped
}

func (q *boundedQueue[T]) pop() (T, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.count == 0 {
		var zero T
		return zero, false
	}

	item := q.items[q.head]

	var zero T

	q.items[q.head] = zero
	q.head = (q.head + 1) % len(q.items)
	q.count--
	q.bytes -= q.size(item)

	return item, true
}

func (q *boundedQueue[T]) discard() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()

	dropped := uint64(0)
	for q.count > 0 {
		dropped += q.removeOldest()
	}

	return dropped
}

func (q *boundedQueue[T]) removeOldest() uint64 {
	item := q.items[q.head]

	var zero T

	q.items[q.head] = zero
	q.head = (q.head + 1) % len(q.items)
	q.count--
	q.bytes -= q.size(item)

	return q.dropCount(item)
}

func (q *boundedQueue[T]) ensureCapacity() {
	if q.count < len(q.items) {
		return
	}

	capacity := max(16, len(q.items)*2)

	items := make([]T, capacity)
	for i := range q.count {
		items[i] = q.items[(q.head+i)%len(q.items)]
	}

	q.items = items
	q.head = 0
}

func newBatcher(cfg Config, metrics *Metrics) *batcher {
	return &batcher{
		cfg:     cfg,
		metrics: metrics,
		sink:    cfg.Sink,
		ingress: newBoundedQueue(cfg.IngressQueueBytes,
			func(frame pulseproto.Frame) int { return pulseproto.HeaderSize + len(frame.Payload) },
			func(pulseproto.Frame) uint64 { return 1 },
		),
		pending: newBoundedQueue(cfg.SinkQueueBytes,
			func(batch queuedBatch) int { return batch.bytes },
			func(batch queuedBatch) uint64 { return uint64(len(batch.frames)) },
		),
	}
}

func (b *batcher) run(ctx context.Context) {
	ticker := time.NewTicker(b.cfg.FlushInterval)
	defer ticker.Stop()

	go b.runSink(ctx)

	var frames []pulseproto.Frame

	batchBytes := 0

	flush := func() {
		if len(frames) == 0 {
			return
		}

		batch := queuedBatch{frames: frames, bytes: batchBytes}
		if dropped := b.pending.push(batch); dropped > 0 {
			b.metrics.addDroppedOverload(dropped)
		}

		frames = nil
		batchBytes = 0
	}

	for {
		select {
		case <-ctx.Done():
			b.metrics.addDroppedOverload(uint64(len(frames)) + b.ingress.discard() + b.pending.discard())
			return
		default:
		}

		if frame, ok := b.ingress.pop(); ok {
			frames = append(frames, frame)

			batchBytes += pulseproto.HeaderSize + len(frame.Payload)
			if (b.cfg.FlushEvents > 0 && len(frames) >= b.cfg.FlushEvents) ||
				(b.cfg.FlushBytes > 0 && batchBytes >= b.cfg.FlushBytes) {
				flush()
			}

			continue
		}

		select {
		case <-ctx.Done():
			b.metrics.addDroppedOverload(uint64(len(frames)) + b.ingress.discard() + b.pending.discard())
			return
		case <-b.ingress.notify:
		case <-ticker.C:
			flush()
		}
	}
}

func (b *batcher) add(ctx context.Context, frame pulseproto.Frame) bool {
	select {
	case <-ctx.Done():
		return false
	default:
	}

	if dropped := b.ingress.push(frame); dropped > 0 {
		b.metrics.addDroppedOverload(dropped)
	}

	return true
}

func (b *batcher) runSink(ctx context.Context) {
	for {
		batch, ok := b.pending.pop()
		if ok {
			if err := b.sink.WriteBatch(ctx, batch.frames); err != nil {
				b.metrics.addSinkWriteError()
				b.metrics.addDroppedSink(uint64(len(batch.frames)))
			} else {
				b.metrics.addBatchFlush()
			}

			continue
		}

		select {
		case <-ctx.Done():
			return
		case <-b.pending.notify:
		}
	}
}
