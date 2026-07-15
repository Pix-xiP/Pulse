package pulseproto

import "sync/atomic"

type Metrics struct {
	emitted        atomic.Uint64
	dropped        atomic.Uint64
	bytesSent      atomic.Uint64
	flushCount     atomic.Uint64
	reconnectCount atomic.Uint64
}

type MetricsSnapshot struct {
	Emitted          uint64
	Dropped          uint64
	BytesSent        uint64
	FlushCount       uint64
	ReconnectCount   uint64
	RingMaxBytes     int
	RingMaxEvents    int
	MemoryProfile    MemoryProfile
	MemoryLimitBytes uint64
}

func (m *Metrics) addEmitted(n uint64) {
	m.emitted.Add(n)
}

func (m *Metrics) addDropped(n uint64) {
	m.dropped.Add(n)
}

func (m *Metrics) addBytesSent(n uint64) {
	m.bytesSent.Add(n)
}

func (m *Metrics) addFlush() {
	m.flushCount.Add(1)
}

func (m *Metrics) addReconnect() {
	m.reconnectCount.Add(1)
}

func (m *Metrics) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		Emitted:        m.emitted.Load(),
		Dropped:        m.dropped.Load(),
		BytesSent:      m.bytesSent.Load(),
		FlushCount:     m.flushCount.Load(),
		ReconnectCount: m.reconnectCount.Load(),
	}
}
