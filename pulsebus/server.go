package pulsebus

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/pix-xip/pulse/pulseproto"
)

var (
	ErrCollectorAlreadyRunning = errors.New("collector already running")
	ErrSocketPathNotSocket     = errors.New("socket path is not a Unix socket")
)

type Server struct {
	cfg     Config
	metrics Metrics
	batcher *batcher
	ln      net.Listener

	mu        sync.Mutex
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	connSlots chan struct{}
}

func NewServer(cfg Config) *Server {
	cfg = cfg.withDefaults()
	s := &Server{
		cfg:       cfg,
		connSlots: make(chan struct{}, cfg.MaxConnections),
	}
	s.batcher = newBatcher(cfg, &s.metrics)

	return s
}

func (s *Server) Metrics() MetricsSnapshot {
	return s.metrics.Snapshot()
}

func (s *Server) ListenAndServe(ctx context.Context) error {
	if ctx == nil {
		return errors.New("context is nil")
	}

	transport, err := pulseproto.NormaliseTransport(s.cfg.Transport)
	if err != nil {
		return err
	}

	if transport == pulseproto.TransportQUIC {
		return pulseproto.ErrUnsupportedTransport
	}

	s.cfg.Transport = transport

	var socketLock *os.File
	if s.cfg.Transport == pulseproto.TransportUnix {
		socketLock, err = prepareUnixSocket(ctx, s.cfg.Address)
		if err != nil {
			return err
		}
		defer func() {
			_ = socketLock.Close()
		}()
	}

	listenerConfig := net.ListenConfig{}
	ln, err := listenerConfig.Listen(ctx, s.cfg.Transport, s.cfg.Address)
	if err != nil {
		return err
	}

	bctx, cancel := context.WithCancel(ctx)
	defer cancel()

	s.mu.Lock()
	s.ln = ln
	s.cancel = cancel
	s.mu.Unlock()

	if s.cfg.Transport == pulseproto.TransportUnix {
		defer func() {
			_ = os.Remove(s.cfg.Address)
		}()

		if err := os.Chmod(s.cfg.Address, 0o660); err != nil {
			_ = ln.Close()
			return err
		}
	}

	go func() {
		<-bctx.Done()

		_ = ln.Close()
	}()

	go s.batcher.run(bctx)

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-bctx.Done():
				s.wg.Wait()
				return nil
			default:
				return err
			}
		}

		select {
		case s.connSlots <- struct{}{}:
			s.metrics.addActiveConnection()
		default:
			s.metrics.addConnectionRejected()
			_ = conn.Close()
			continue
		}

		s.wg.Add(1)
		go func(c net.Conn) {
			defer func() {
				<-s.connSlots
				s.metrics.removeActiveConnection()
				s.wg.Done()
			}()

			s.handleConn(bctx, c)
		}(conn)
	}
}

func prepareUnixSocket(ctx context.Context, path string) (*os.File, error) {
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}

	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrCollectorAlreadyRunning
		}

		return nil, err
	}

	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return lock, nil
	}
	if err != nil {
		_ = lock.Close()
		return nil, err
	}
	if info.Mode()&os.ModeSocket == 0 {
		_ = lock.Close()
		return nil, ErrSocketPathNotSocket
	}

	probeCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	conn, err := (&net.Dialer{}).DialContext(probeCtx, pulseproto.TransportUnix, path)
	if err == nil {
		_ = conn.Close()
		_ = lock.Close()
		return nil, ErrCollectorAlreadyRunning
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		_ = lock.Close()
		return nil, fmt.Errorf("probe Unix socket: %w", err)
	}

	if err := os.Remove(path); err != nil {
		_ = lock.Close()
		return nil, err
	}

	return lock, nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	cancel := s.cancel
	ln := s.ln
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	if ln != nil {
		_ = ln.Close()
	}

	ch := make(chan struct{})

	go func() {
		s.wg.Wait()
		close(ch)
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ch:
		return nil
	}
}

func (s *Server) handleConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()

	done := make(chan struct{})

	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-done:
		}
	}()

	defer close(done)

	buf := make([]byte, 0, s.cfg.ReadBufferBytes)
	tmp := make([]byte, s.cfg.ReadBufferBytes)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		n, err := conn.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
		}

		consumedTotal := 0
		for consumedTotal < len(buf) {
			frame, consumed, decErr := pulseproto.DecodeFrame(buf[consumedTotal:], s.cfg.MaxPayloadBytes)
			if errors.Is(decErr, pulseproto.ErrNeedMore) {
				break
			}

			if decErr != nil {
				s.metrics.addDecodeError()
				return
			}

			payload := make([]byte, len(frame.Payload))
			copy(payload, frame.Payload)
			frame.Payload = payload

			s.metrics.addReceived(1)
			_ = s.batcher.add(ctx, frame)

			consumedTotal += consumed
		}

		if consumedTotal > 0 {
			buf = compactReadBuffer(buf, consumedTotal)
		}

		if err != nil {
			return
		}
	}
}

func compactReadBuffer(buf []byte, consumed int) []byte {
	remaining := len(buf) - consumed
	copy(buf, buf[consumed:])

	return buf[:remaining]
}
