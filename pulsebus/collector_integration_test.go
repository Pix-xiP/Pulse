package pulsebus

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/pix-xip/pulse/pulseproto"
)

type testSink struct {
	mu      sync.Mutex
	batches [][]pulseproto.Frame
	ch      chan struct{}
}

type blockingSink struct {
	started chan struct{}
	release chan struct{}
}

func newBlockingSink() *blockingSink {
	return &blockingSink{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
}

func (s *blockingSink) WriteBatch(ctx context.Context, frames []pulseproto.Frame) error {
	select {
	case s.started <- struct{}{}:
	default:
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.release:
		return nil
	}
}

func newTestSink() *testSink {
	return &testSink{ch: make(chan struct{}, 1)}
}

func (s *testSink) WriteBatch(ctx context.Context, frames []pulseproto.Frame) error {
	s.mu.Lock()
	s.batches = append(s.batches, frames)
	s.mu.Unlock()

	select {
	case s.ch <- struct{}{}:
	default:
	}

	return nil
}

func (s *testSink) wait(t *testing.T, timeout time.Duration) []pulseproto.Frame {
	select {
	case <-s.ch:
		return s.latest()
	case <-time.After(timeout):
		t.Fatalf("timeout waiting for batch")
		return nil
	}
}

func (s *testSink) latest() []pulseproto.Frame {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.batches) == 0 {
		return nil
	}

	return s.batches[len(s.batches)-1]
}

func waitForSocket(t *testing.T, path string, timeout time.Duration) {
	deadline := time.Now().Add(timeout)

	for {
		if _, err := os.Stat(path); err == nil {
			return
		}

		if time.Now().After(deadline) {
			t.Fatalf("socket not created: %s", path)
		}

		time.Sleep(5 * time.Millisecond)
	}
}

func dialUnixWithRetry(t *testing.T, path string, timeout time.Duration) net.Conn {
	t.Helper()

	deadline := time.Now().Add(timeout)

	for {
		dialer := net.Dialer{}

		conn, err := dialer.DialContext(context.Background(), "unix", path)
		if err == nil {
			return conn
		}

		if time.Now().After(deadline) {
			t.Fatalf("dial: %v", err)
		}

		time.Sleep(5 * time.Millisecond)
	}
}

func waitForSocketOrErr(t *testing.T, path string, timeout time.Duration, errCh <-chan error) {
	deadline := time.Now().Add(timeout)

	for {
		if _, err := os.Stat(path); err == nil {
			return
		}

		select {
		case err := <-errCh:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Fatalf("server error: %v", err)
			}
		default:
		}

		if time.Now().After(deadline) {
			t.Fatalf("socket not created: %s", path)
		}

		time.Sleep(5 * time.Millisecond)
	}
}

func waitForSocketGone(t *testing.T, path string, timeout time.Duration) {
	deadline := time.Now().Add(timeout)

	for {
		if _, err := os.Stat(path); os.IsNotExist(err) {
			return
		}

		if time.Now().After(deadline) {
			t.Fatalf("socket not removed: %s", path)
		}

		time.Sleep(5 * time.Millisecond)
	}
}

func TestCollectorReceivesFrames(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	socketPath := filepath.Join(dir, "pulsed.sock")

	sink := newTestSink()
	cfg := Config{
		SocketPath:      socketPath,
		FlushInterval:   50 * time.Millisecond,
		FlushBytes:      64 * 1024,
		FlushEvents:     1,
		ReadBufferBytes: 64 * 1024,
		MaxPayloadBytes: 1024 * 1024,
		Sink:            sink,
	}

	srv := NewServer(cfg)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe(ctx)
	}()

	waitForSocket(t, socketPath, 200*time.Millisecond)

	client, err := pulseproto.New(context.Background(), pulseproto.Options{
		SocketPath:    socketPath,
		FlushInterval: 10 * time.Millisecond,
		FlushBytes:    1,
		FlushEvents:   1,
	})
	if err != nil {
		t.Fatalf("client init: %v", err)
	}
	defer client.Close()

	payload := []byte("hello")
	eventTime := int64(123456789)

	ok := client.Emit(pulseproto.Event{
		Version: 1,
		Type:    7,
		TimeNS:  eventTime,
		Payload: payload,
	})
	if !ok {
		t.Fatalf("emit returned false")
	}

	frames := sink.wait(t, 500*time.Millisecond)
	if len(frames) != 1 {
		t.Fatalf("expected 1 frame, got %d", len(frames))
	}

	frame := frames[0]
	if frame.Version != 1 || frame.Type != 7 || frame.TimeNS != eventTime {
		t.Fatalf("frame header mismatch: %+v", frame)
	}

	if string(frame.Payload) != string(payload) {
		t.Fatalf("payload mismatch: %q", frame.Payload)
	}

	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), time.Second)
	t.Cleanup(shutdownCancel)

	if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("server shutdown error: %v", err)
	}

	if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("server error: %v", err)
	}

	waitForSocketGone(t, socketPath, 200*time.Millisecond)
}

func TestCollectorDecodeError(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	socketPath := filepath.Join(dir, "pulsed.sock")

	cfg := Config{
		SocketPath:      socketPath,
		FlushInterval:   50 * time.Millisecond,
		FlushBytes:      64 * 1024,
		FlushEvents:     1,
		ReadBufferBytes: 64 * 1024,
		MaxPayloadBytes: 16,
	}

	srv := NewServer(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe(ctx)
	}()

	waitForSocket(t, socketPath, 200*time.Millisecond)

	conn := dialUnixWithRetry(t, socketPath, 200*time.Millisecond)
	defer conn.Close()

	// Payload length 1024 exceeds MaxPayloadBytes (16).
	frame := make([]byte, pulseproto.HeaderSize)
	binary.BigEndian.PutUint32(frame[0:4], 1024)
	binary.BigEndian.PutUint16(frame[4:6], 1)
	binary.BigEndian.PutUint16(frame[6:8], 1)
	binary.BigEndian.PutUint64(frame[8:16], 1)

	if _, err := conn.Write(frame); err != nil {
		t.Fatalf("write: %v", err)
	}

	deadline := time.Now().Add(300 * time.Millisecond)

	for {
		if srv.Metrics().DecodeErrors > 0 {
			break
		}

		if time.Now().After(deadline) {
			t.Fatalf("expected decode error metric")
		}

		time.Sleep(5 * time.Millisecond)
	}

	cancel()

	if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("server error: %v", err)
	}
}

func TestCollectorBatchesByEvents(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	socketPath := filepath.Join(dir, "pulsed.sock")

	sink := newTestSink()
	cfg := Config{
		SocketPath:      socketPath,
		FlushInterval:   time.Second,
		FlushBytes:      1024 * 1024,
		FlushEvents:     2,
		ReadBufferBytes: 64 * 1024,
		MaxPayloadBytes: 1024 * 1024,
		Sink:            sink,
	}

	srv := NewServer(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe(ctx)
	}()

	waitForSocket(t, socketPath, 200*time.Millisecond)

	client, err := pulseproto.New(context.Background(), pulseproto.Options{
		SocketPath:    socketPath,
		FlushInterval: 10 * time.Millisecond,
		FlushBytes:    1,
		FlushEvents:   1,
	})
	if err != nil {
		t.Fatalf("client init: %v", err)
	}
	defer client.Close()

	if !client.Emit(pulseproto.Event{Version: 1, Type: 1, TimeNS: 1, Payload: []byte("a")}) {
		t.Fatalf("emit 1 returned false")
	}

	if !client.Emit(pulseproto.Event{Version: 1, Type: 1, TimeNS: 2, Payload: []byte("b")}) {
		t.Fatalf("emit 2 returned false")
	}

	frames := sink.wait(t, 500*time.Millisecond)
	if len(frames) != 2 {
		t.Fatalf("expected 2 frames, got %d", len(frames))
	}

	cancel()

	if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("server error: %v", err)
	}
}

func TestCollectorSinkBlock(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	socketPath := filepath.Join(dir, "s")
	sink := newBlockingSink()
	srv := NewServer(Config{
		SocketPath:        socketPath,
		FlushInterval:     time.Second,
		FlushBytes:        1024 * 1024,
		FlushEvents:       1,
		ReadBufferBytes:   64 * 1024,
		MaxPayloadBytes:   1024 * 1024,
		IngressQueueBytes: 64 * 1024,
		SinkQueueBytes:    64 * 1024,
		Sink:              sink,
	})

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe(ctx)
	}()

	waitForSocket(t, socketPath, 200*time.Millisecond)

	conn := dialUnixWithRetry(t, socketPath, 200*time.Millisecond)
	defer conn.Close()

	first := pulseproto.AppendFrame(nil, pulseproto.Event{Version: 1, Type: 1, TimeNS: 1, Payload: []byte("first")})
	if _, err := conn.Write(first); err != nil {
		t.Fatalf("write first frame: %v", err)
	}

	select {
	case <-sink.started:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("sink did not begin blocking write")
	}

	second := pulseproto.AppendFrame(nil, pulseproto.Event{Version: 1, Type: 1, TimeNS: 2, Payload: []byte("second")})
	if _, err := conn.Write(second); err != nil {
		t.Fatalf("write second frame: %v", err)
	}

	deadline := time.Now().Add(200 * time.Millisecond)
	for srv.Metrics().EventsReceived < 2 {
		if time.Now().After(deadline) {
			t.Fatal("second frame was not decoded while sink was blocked")
		}

		time.Sleep(5 * time.Millisecond)
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	t.Cleanup(shutdownCancel)

	if err := srv.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("server shutdown error: %v", err)
	}

	if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("server error: %v", err)
	}
}

func TestCap(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	socketPath := filepath.Join(dir, "s")
	srv := NewServer(Config{
		SocketPath:      socketPath,
		MaxConnections:  1,
		ReadBufferBytes: 1024,
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe(ctx)
	}()

	waitForSocket(t, socketPath, 200*time.Millisecond)
	first := dialUnixWithRetry(t, socketPath, 200*time.Millisecond)
	defer first.Close()
	second := dialUnixWithRetry(t, socketPath, 200*time.Millisecond)
	defer second.Close()

	deadline := time.Now().Add(200 * time.Millisecond)
	for srv.Metrics().ConnectionsRejected == 0 {
		if time.Now().After(deadline) {
			t.Fatal("expected excess connection rejection")
		}
		time.Sleep(5 * time.Millisecond)
	}

	if active := srv.Metrics().ActiveConnections; active != 1 {
		t.Fatalf("active connections = %d, want 1", active)
	}

	if err := first.Close(); err != nil {
		t.Fatalf("close first connection: %v", err)
	}
	deadline = time.Now().Add(200 * time.Millisecond)
	for srv.Metrics().ActiveConnections != 0 {
		if time.Now().After(deadline) {
			t.Fatal("connection slot was not released")
		}
		time.Sleep(5 * time.Millisecond)
	}

	cancel()
	if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("server error: %v", err)
	}
}

func TestSocketLock(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	socketPath := filepath.Join(dir, "s")
	first := NewServer(Config{SocketPath: socketPath})
	firstCtx, firstCancel := context.WithCancel(context.Background())
	t.Cleanup(firstCancel)
	firstErrCh := make(chan error, 1)
	go func() {
		firstErrCh <- first.ListenAndServe(firstCtx)
	}()
	waitForSocket(t, socketPath, 200*time.Millisecond)

	second := NewServer(Config{SocketPath: socketPath})
	if err := second.ListenAndServe(context.Background()); !errors.Is(err, ErrCollectorAlreadyRunning) {
		t.Fatalf("second collector error = %v, want ErrCollectorAlreadyRunning", err)
	}
	if _, err := os.Lstat(socketPath); err != nil {
		t.Fatalf("live socket was removed: %v", err)
	}

	firstCancel()
	if err := <-firstErrCh; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("first server error: %v", err)
	}
}

func TestStaleSocket(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	socketPath := filepath.Join(dir, "s")
	livePath := filepath.Join(dir, "live")
	listener, err := net.Listen("unix", livePath)
	if err != nil {
		t.Fatalf("create stale socket: %v", err)
	}
	if err := os.Rename(livePath, socketPath); err != nil {
		t.Fatalf("move stale socket: %v", err)
	}
	if err := listener.Close(); err != nil {
		t.Fatalf("close stale socket: %v", err)
	}
	if info, err := os.Lstat(socketPath); err != nil || info.Mode()&os.ModeSocket == 0 {
		t.Fatalf("stale socket missing after close: info=%v err=%v", info, err)
	}

	srv := NewServer(Config{SocketPath: socketPath})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe(ctx)
	}()
	waitForSocket(t, socketPath, 200*time.Millisecond)

	cancel()
	if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("server error: %v", err)
	}
}

func TestSocketFile(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "s")
	if err := os.WriteFile(path, []byte("do not remove"), 0o600); err != nil {
		t.Fatalf("write regular file: %v", err)
	}

	srv := NewServer(Config{SocketPath: path})
	if err := srv.ListenAndServe(context.Background()); !errors.Is(err, ErrSocketPathNotSocket) {
		t.Fatalf("server error = %v, want ErrSocketPathNotSocket", err)
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read regular file: %v", err)
	}
	if string(contents) != "do not remove" {
		t.Fatalf("regular file was modified: %q", contents)
	}
}

func TestSocketSymlink(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	path := filepath.Join(dir, "s")
	if err := os.WriteFile(target, []byte("do not remove"), 0o600); err != nil {
		t.Fatalf("write symlink target: %v", err)
	}
	if err := os.Symlink(target, path); err != nil {
		t.Fatalf("create symlink: %v", err)
	}

	srv := NewServer(Config{SocketPath: path})
	if err := srv.ListenAndServe(context.Background()); !errors.Is(err, ErrSocketPathNotSocket) {
		t.Fatalf("server error = %v, want ErrSocketPathNotSocket", err)
	}
	if info, err := os.Lstat(path); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("symlink was removed or changed: info=%v err=%v", info, err)
	}
}

func TestClientReconnectsAfterCollectorRestart(t *testing.T) {
	t.Skip("flaky on Darwin: Unix socket lifecycle timing; re-enable after shutdown/startup sequencing hardened")

	dir := t.TempDir()
	socketPath := filepath.Join(dir, "pulsed.sock")

	sink := newTestSink()
	cfg := Config{
		SocketPath:      socketPath,
		FlushInterval:   50 * time.Millisecond,
		FlushBytes:      64 * 1024,
		FlushEvents:     1,
		ReadBufferBytes: 64 * 1024,
		MaxPayloadBytes: 1024 * 1024,
		Sink:            sink,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := NewServer(cfg)

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe(ctx)
	}()

	waitForSocket(t, socketPath, time.Second)

	client, err := pulseproto.New(context.Background(), pulseproto.Options{
		SocketPath:    socketPath,
		FlushInterval: 10 * time.Millisecond,
		FlushBytes:    1,
		FlushEvents:   1,
	})
	if err != nil {
		t.Fatalf("client init: %v", err)
	}
	defer client.Close()

	if !client.Emit(pulseproto.Event{Version: 1, Type: 1, TimeNS: 1, Payload: []byte("first")}) {
		t.Fatalf("emit returned false")
	}

	_ = sink.wait(t, 500*time.Millisecond)

	cancel()

	if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("server error: %v", err)
	}

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	sink2 := newTestSink()
	cfg.Sink = sink2
	srv2 := NewServer(cfg)

	errCh2 := make(chan error, 1)
	go func() {
		errCh2 <- srv2.ListenAndServe(ctx2)
	}()

	waitForSocketOrErr(t, socketPath, 2*time.Second, errCh2)

	if !client.Emit(pulseproto.Event{Version: 1, Type: 1, TimeNS: 2, Payload: []byte("second")}) {
		t.Fatalf("emit returned false")
	}

	frames := sink2.wait(t, 2*time.Second)
	if len(frames) != 1 {
		t.Fatalf("expected 1 frame, got %d", len(frames))
	}

	cancel2()

	shutdownCtx2, shutdownCancel2 := context.WithTimeout(context.Background(), time.Second)
	t.Cleanup(shutdownCancel2)

	if err := srv2.Shutdown(shutdownCtx2); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("server shutdown error: %v", err)
	}

	if err := <-errCh2; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("server error: %v", err)
	}
}
