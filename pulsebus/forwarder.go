package pulsebus

import (
	"context"
	"time"

	"github.com/pix-xip/pulse/pulseproto"
)

// Batch represents a windowed batch of frames.
type Batch struct {
	Frames    []pulseproto.Frame
	Bytes     int
	StartTime time.Time
	EndTime   time.Time
}

// Forwarder sends batches to downstream systems like databases or alternate sockets.
// It is a convenience abstraction layered on top of Sink.
// Internally, Config.withDefaults wraps it with ForwarderSink to satisfy Sink.
type Forwarder interface {
	Send(ctx context.Context, batch Batch) error
	Close() error
}

// ForwarderSink adapts a Forwarder to the Sink interface.
type ForwarderSink struct {
	Forwarder Forwarder
}

func (s ForwarderSink) WriteBatch(ctx context.Context, frames []pulseproto.Frame) error {
	if s.Forwarder == nil {
		return nil
	}

	startTime := time.Now()
	if len(frames) > 0 {
		startTime = time.Unix(0, frames[0].TimeNS)
	}

	batch := Batch{
		Frames:    frames,
		Bytes:     framesBytes(frames),
		StartTime: startTime,
		EndTime:   time.Now(),
	}

	return s.Forwarder.Send(ctx, batch)
}

func framesBytes(frames []pulseproto.Frame) int {
	bytes := 0
	for _, frame := range frames {
		bytes += pulseproto.HeaderSize + len(frame.Payload)
	}

	return bytes
}
