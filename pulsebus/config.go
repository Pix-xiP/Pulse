package pulsebus

import (
	"time"

	"github.com/pix-xip/pulse/pulseproto"
)

const DefaultSocketPath = "/run/pulse/pulsed.sock"

const (
	defaultFlushInterval  = 250 * time.Millisecond
	defaultFlushBytes     = 256 * 1024
	defaultReadBuffer     = 256 * 1024
	defaultMaxPayload     = 2 * 1024 * 1024
	defaultMaxConnections = 256
)

type Config struct {
	Transport string
	Address   string

	// SocketPath is deprecated; use Address with TransportUnix.
	SocketPath string

	FlushInterval time.Duration
	FlushBytes    int
	FlushEvents   int

	ReadBufferBytes int
	MaxPayloadBytes uint32
	// MaxConnections bounds concurrent accepted connections.
	MaxConnections int

	// IngressQueueBytes bounds decoded frames waiting to be batched.
	IngressQueueBytes int
	// SinkQueueBytes bounds complete batches waiting for the sink.
	SinkQueueBytes int

	// Forwarder is an optional higher-level sender for batches.
	// If set, it takes precedence over Sink.
	Forwarder Forwarder
	Sink      Sink
}

func (c Config) withDefaults() Config {
	if c.Transport == "" {
		c.Transport = pulseproto.TransportUnix
	}

	if c.Address == "" {
		switch {
		case c.SocketPath != "":
			c.Address = c.SocketPath
		case c.Transport == pulseproto.TransportTCP:
			c.Address = pulseproto.DefaultTCPAddress
		default:
			c.Address = DefaultSocketPath
		}
	}

	if c.SocketPath == "" && c.Transport == pulseproto.TransportUnix {
		c.SocketPath = c.Address
	}

	if c.FlushInterval <= 0 {
		c.FlushInterval = defaultFlushInterval
	}

	if c.FlushBytes <= 0 {
		c.FlushBytes = defaultFlushBytes
	}

	if c.ReadBufferBytes <= 0 {
		c.ReadBufferBytes = defaultReadBuffer
	}

	if c.MaxPayloadBytes <= 0 {
		c.MaxPayloadBytes = defaultMaxPayload
	}

	if c.MaxConnections <= 0 {
		c.MaxConnections = defaultMaxConnections
	}

	queueBytes := max(4*c.FlushBytes, int(c.MaxPayloadBytes)+pulseproto.HeaderSize)
	if c.IngressQueueBytes <= 0 {
		c.IngressQueueBytes = queueBytes
	}

	if c.SinkQueueBytes <= 0 {
		c.SinkQueueBytes = queueBytes
	}

	if c.Forwarder != nil {
		c.Sink = ForwarderSink{Forwarder: c.Forwarder}
	}

	if c.Sink == nil {
		c.Sink = &CountingSink{}
	}

	return c
}
