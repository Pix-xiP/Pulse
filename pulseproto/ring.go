package pulseproto

import (
	"sync"
)

type ringBuffer struct {
	mu         sync.Mutex
	buf        [][]byte
	head       int
	tail       int
	size       int
	totalBytes int
	maxEvents  int
	maxBytes   int
	closed     bool
}

func newRingBuffer(maxEvents int, maxBytes int) *ringBuffer {
	r := &ringBuffer{
		buf:       make([][]byte, maxEvents),
		maxEvents: maxEvents,
		maxBytes:  maxBytes,
	}

	return r
}

func (r *ringBuffer) close() {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
}

func (r *ringBuffer) len() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.size
}

func (r *ringBuffer) bytes() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.totalBytes
}

// push adds a frame, dropping oldest as needed. Returns accepted and dropped count.
func (r *ringBuffer) push(frame []byte) (bool, int) {
	if len(frame) > r.maxBytes {
		return false, 0
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return false, 0
	}

	dropped := 0

	for r.size >= r.maxEvents || r.totalBytes+len(frame) > r.maxBytes {
		r.dropOldestLocked()

		dropped++
	}

	r.buf[r.tail] = frame
	r.tail = (r.tail + 1) % r.maxEvents
	r.size++
	r.totalBytes += len(frame)

	return true, dropped
}

// popBatch removes up to maxBytes/maxEvents and returns frames.
// If maxBytes or maxEvents is 0, that limit is ignored.
func (r *ringBuffer) popBatch(maxBytes int, maxEvents int) [][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.size == 0 {
		return nil
	}

	if maxEvents <= 0 {
		maxEvents = r.maxEvents
	}

	frames := make([][]byte, 0, maxEvents)
	batchBytes := 0

	for r.size > 0 && len(frames) < maxEvents {
		next := r.buf[r.head]

		nextLen := len(next)
		if maxBytes > 0 && batchBytes+nextLen > maxBytes && len(frames) > 0 {
			break
		}

		// if maxBytes > 0 && nextLen > maxBytes && len(frames) == 0 {
		// 	// Send a large frame alone.
		// }

		r.buf[r.head] = nil
		r.head = (r.head + 1) % r.maxEvents
		r.size--
		r.totalBytes -= nextLen

		frames = append(frames, next)
		batchBytes += nextLen
	}

	return frames
}

// pushFrontBatch requeues frames at the head, dropping oldest if needed.
func (r *ringBuffer) pushFrontBatch(frames [][]byte) int {
	if len(frames) == 0 {
		return 0
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return 0
	}

	dropped := 0

	for i := len(frames) - 1; i >= 0; i-- {
		frame := frames[i]
		if len(frame) > r.maxBytes {
			continue
		}

		for r.size >= r.maxEvents || r.totalBytes+len(frame) > r.maxBytes {
			r.dropOldestLocked()

			dropped++
		}

		r.head = (r.head - 1 + r.maxEvents) % r.maxEvents
		r.buf[r.head] = frame
		r.size++
		r.totalBytes += len(frame)
	}

	return dropped
}

func (r *ringBuffer) dropOldestLocked() {
	if r.size == 0 {
		return
	}

	oldest := r.buf[r.head]
	r.buf[r.head] = nil
	r.head = (r.head + 1) % r.maxEvents
	r.size--
	r.totalBytes -= len(oldest)
}
