package pulseproto

import (
	"bytes"
	"errors"
	"testing"
)

func TestAppendDecodeFrame(t *testing.T) {
	t.Parallel()

	event := Event{
		Version: 1,
		Type:    42,
		TimeNS:  123456789,
		Payload: []byte("hello"),
	}

	buf := AppendFrame(nil, event)

	frame, n, err := DecodeFrame(buf, 1024)
	if err != nil {
		t.Fatalf("decode error: %v", err)
	}

	if n != len(buf) {
		t.Fatalf("expected bytes consumed %d, got %d", len(buf), n)
	}

	if frame.Version != event.Version || frame.Type != event.Type || frame.TimeNS != event.TimeNS {
		t.Fatalf("header mismatch: %+v", frame)
	}

	if !bytes.Equal(frame.Payload, event.Payload) {
		t.Fatalf("payload mismatch: %q", frame.Payload)
	}
}

func TestDecodeFrameNeedMore(t *testing.T) {
	t.Parallel()

	_, _, err := DecodeFrame([]byte{1, 2, 3}, 0)
	if !errors.Is(err, ErrNeedMore) {
		t.Fatalf("expected ErrNeedMore, got %v", err)
	}
}
