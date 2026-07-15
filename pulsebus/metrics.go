package pulsebus

import "sync/atomic"

type Metrics struct {
	eventsReceived        atomic.Uint64
	eventsDroppedOverload atomic.Uint64
	eventsDroppedSink     atomic.Uint64
	decodeErrors          atomic.Uint64
	sinkWriteErrors       atomic.Uint64
	batchFlushes          atomic.Uint64
	connectionsRejected   atomic.Uint64
	activeConnections     atomic.Uint64
}

type MetricsSnapshot struct {
	EventsReceived        uint64
	EventsDroppedOverload uint64
	EventsDroppedSink     uint64
	DecodeErrors          uint64
	SinkWriteErrors       uint64
	BatchFlushes          uint64
	ConnectionsRejected   uint64
	ActiveConnections     uint64
}

func (m *Metrics) addReceived(n uint64) {
	m.eventsReceived.Add(n)
}

func (m *Metrics) addDroppedOverload(n uint64) {
	m.eventsDroppedOverload.Add(n)
}

func (m *Metrics) addDroppedSink(n uint64) {
	m.eventsDroppedSink.Add(n)
}

func (m *Metrics) addDecodeError() {
	m.decodeErrors.Add(1)
}

func (m *Metrics) addSinkWriteError() {
	m.sinkWriteErrors.Add(1)
}

func (m *Metrics) addBatchFlush() {
	m.batchFlushes.Add(1)
}

func (m *Metrics) addConnectionRejected() {
	m.connectionsRejected.Add(1)
}

func (m *Metrics) addActiveConnection() {
	m.activeConnections.Add(1)
}

func (m *Metrics) removeActiveConnection() {
	m.activeConnections.Add(^uint64(0))
}

func (m *Metrics) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		EventsReceived:        m.eventsReceived.Load(),
		EventsDroppedOverload: m.eventsDroppedOverload.Load(),
		EventsDroppedSink:     m.eventsDroppedSink.Load(),
		DecodeErrors:          m.decodeErrors.Load(),
		SinkWriteErrors:       m.sinkWriteErrors.Load(),
		BatchFlushes:          m.batchFlushes.Load(),
		ConnectionsRejected:   m.connectionsRejected.Load(),
		ActiveConnections:     m.activeConnections.Load(),
	}
}
