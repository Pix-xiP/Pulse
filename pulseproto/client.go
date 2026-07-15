package pulseproto

import (
	"context"
	"errors"
	"net"
	"time"
)

type Client interface {
	Emit(e Event) bool
	Close() error
	Metrics() MetricsSnapshot
}

type client struct {
	ctx    context.Context
	cancel context.CancelFunc
	opts   Options

	ring *ringBuffer

	metrics Metrics

	resolvedMemoryProfile   MemoryProfile
	resolvedMemoryLimitByte uint64

	notify chan struct{}
	closed chan struct{}
}

func New(ctx context.Context, opts Options) (Client, error) {
	if ctx == nil {
		return nil, errors.New("context is nil")
	}

	opts, err := opts.withDefaults()
	if err != nil {
		return nil, err
	}

	transport, err := NormaliseTransport(opts.Transport)
	if err != nil {
		return nil, err
	}

	if transport == TransportQUIC {
		return nil, ErrUnsupportedTransport
	}

	opts.Transport = transport
	if opts.Address == "" {
		return nil, errors.New("address is required")
	}

	if opts.RingMaxEvents <= 0 || opts.RingMaxBytes <= 0 {
		return nil, errors.New("ring limits must be positive")
	}

	cctx, cancel := context.WithCancel(ctx)
	c := &client{
		ctx:                     cctx,
		cancel:                  cancel,
		opts:                    opts,
		ring:                    newRingBuffer(opts.RingMaxEvents, opts.RingMaxBytes),
		resolvedMemoryProfile:   opts.MemoryProfile,
		resolvedMemoryLimitByte: opts.ResolvedMemoryLimitBytes,
		notify:                  make(chan struct{}, 1),
		closed:                  make(chan struct{}),
	}

	go c.run()

	return c, nil
}

func (c *client) Emit(e Event) bool {
	if c.opts.MaxPayloadBytes > 0 && len(e.Payload) > int(c.opts.MaxPayloadBytes) {
		c.metrics.addDropped(1)
		return false
	}

	frame := AppendFrame(nil, e)

	accepted, dropped := c.ring.push(frame)
	if dropped > 0 {
		c.metrics.addDropped(uint64(dropped))
	}

	if !accepted {
		c.metrics.addDropped(1)
		return false
	}

	c.metrics.addEmitted(1)

	if c.ring.len() >= c.opts.FlushEvents && c.opts.FlushEvents > 0 {
		c.signal()
		return true
	}

	if c.ring.bytes() >= c.opts.FlushBytes && c.opts.FlushBytes > 0 {
		c.signal()
	}

	return true
}

func (c *client) Close() error {
	c.ring.close()
	c.cancel()
	<-c.closed

	return nil
}

func (c *client) Metrics() MetricsSnapshot {
	snap := c.metrics.Snapshot()
	snap.RingMaxBytes = c.opts.RingMaxBytes
	snap.RingMaxEvents = c.opts.RingMaxEvents
	snap.MemoryProfile = c.resolvedMemoryProfile
	snap.MemoryLimitBytes = c.resolvedMemoryLimitByte

	return snap
}

func (c *client) signal() {
	select {
	case c.notify <- struct{}{}:
	default:
	}
}

func (c *client) run() {
	defer close(c.closed)

	ticker := time.NewTicker(c.opts.FlushInterval)
	defer ticker.Stop()

	var conn net.Conn

	backoff := c.opts.ReconnectBackoff.Min

	flush := func() {
		frames := c.ring.popBatch(c.opts.FlushBytes, c.opts.FlushEvents)
		if len(frames) == 0 {
			return
		}

		if conn == nil {
			var err error

			conn, backoff, err = c.connect(backoff)
			if err != nil {
				c.ring.pushFrontBatch(frames)
				return
			}
		}

		batchSize := 0
		for _, frame := range frames {
			batchSize += len(frame)
		}

		buf := make([]byte, 0, batchSize)
		for _, frame := range frames {
			buf = append(buf, frame...)
		}

		if c.opts.WriteTimeout > 0 {
			_ = conn.SetWriteDeadline(time.Now().Add(c.opts.WriteTimeout))
		}

		_, err := conn.Write(buf)
		if err != nil {
			_ = conn.Close()
			conn = nil

			dropped := c.ring.pushFrontBatch(frames)
			if dropped > 0 {
				c.metrics.addDropped(uint64(dropped))
			}

			return
		}

		c.metrics.addBytesSent(uint64(len(buf)))
		c.metrics.addFlush()
	}

	for {
		select {
		case <-c.ctx.Done():
			if conn != nil {
				_ = conn.Close()
			}

			return
		case <-ticker.C:
			flush()
		case <-c.notify:
			flush()
		}
	}
}

func (c *client) connect(backoff time.Duration) (net.Conn, time.Duration, error) {
	for {
		select {
		case <-c.ctx.Done():
			return nil, backoff, c.ctx.Err()
		default:
		}

		var conn net.Conn

		var err error

		switch c.opts.Transport {
		case TransportUnix:
			dialer := net.Dialer{}
			conn, err = dialer.DialContext(c.ctx, "unix", c.opts.Address)
		case TransportTCP:
			dialer := net.Dialer{}
			conn, err = dialer.DialContext(c.ctx, "tcp", c.opts.Address)
		case TransportQUIC:
			return nil, backoff, ErrUnsupportedTransport
		default:
			return nil, backoff, ErrUnsupportedTransport
		}

		if err == nil {
			return conn, c.opts.ReconnectBackoff.Min, nil
		}

		c.metrics.addReconnect()

		if backoff <= 0 {
			backoff = c.opts.ReconnectBackoff.Min
		}

		if backoff > c.opts.ReconnectBackoff.Max {
			backoff = c.opts.ReconnectBackoff.Max
		}

		t := time.NewTimer(backoff)
		select {
		case <-c.ctx.Done():
			t.Stop()
			return nil, backoff, c.ctx.Err()
		case <-t.C:
		}

		backoff *= 2
		if backoff > c.opts.ReconnectBackoff.Max {
			backoff = c.opts.ReconnectBackoff.Max
		}
	}
}
