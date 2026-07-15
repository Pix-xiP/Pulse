package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/pix-xip/pulse/pulsebus"
	"github.com/pix-xip/pulse/pulseproto"
)

const typeProducerEvent pulseproto.Type = 300

type ProducerEvent struct {
	ProducerID string
	Sequence   int
	SentAtNS   int64
	Message    string
}

type fileSink struct {
	mu   sync.Mutex
	file *os.File
}

func newFileSink(path string) (*fileSink, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}

	return &fileSink{file: f}, nil
}

func (s *fileSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.file == nil {
		return nil
	}

	err := s.file.Close()
	s.file = nil

	return err
}

func (s *fileSink) WriteBatch(ctx context.Context, frames []pulseproto.Frame) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.file == nil {
		return errors.New("sink file is closed")
	}

	for _, frame := range frames {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		line, err := formatFrameLine(frame)
		if err != nil {
			return err
		}

		if _, err := s.file.WriteString(line); err != nil {
			return err
		}
	}

	return nil
}

func formatFrameLine(frame pulseproto.Frame) (string, error) {
	if frame.Type != typeProducerEvent {
		return fmt.Sprintf(
			"time_ns=%d type=%d version=%d payload_bytes=%d\n",
			frame.TimeNS,
			frame.Type,
			frame.Version,
			len(frame.Payload),
		), nil
	}

	var event ProducerEvent
	if err := msgpack.Unmarshal(frame.Payload, &event); err != nil {
		return "", err
	}

	return fmt.Sprintf(
		"time_ns=%d producer=%s seq=%d message=%q\n",
		frame.TimeNS,
		event.ProducerID,
		event.Sequence,
		event.Message,
	), nil
}

func main() {
	var (
		role        string
		transport   string
		addr        string
		outputFile  string
		producerID  string
		memProfile  string
		count       int
		interval    time.Duration
		flushEvents int
	)

	flag.StringVar(&role, "role", "collector", "Role: collector or producer")
	flag.StringVar(&transport, "transport", pulseproto.TransportTCP, "Transport: unix or tcp")
	flag.StringVar(&addr, "addr", pulseproto.DefaultTCPAddress, "Address: socket path for unix, host:port for tcp")
	flag.StringVar(&outputFile, "out", "./pulse-events.log", "Collector output file path")
	flag.StringVar(&producerID, "producer-id", "producer-a", "Producer identity")
	flag.StringVar(&memProfile, "memory-profile", string(pulseproto.BalancedMem), "Producer memory profile: low_mem, balanced_mem, high_throughput, auto")
	flag.IntVar(&count, "count", 10, "Number of events to emit")
	flag.DurationVar(&interval, "interval", 100*time.Millisecond, "Delay between emitted events")
	flag.IntVar(&flushEvents, "flush-events", 1, "Collector flush events threshold")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	switch role {
	case "collector":
		if err := runCollector(ctx, transport, addr, outputFile, flushEvents); err != nil && !errors.Is(err, context.Canceled) {
			fmt.Fprintf(os.Stderr, "collector error: %v\n", err)
			os.Exit(1)
		}
	case "producer":
		if err := runProducer(ctx, transport, addr, producerID, memProfile, count, interval); err != nil && !errors.Is(err, context.Canceled) {
			fmt.Fprintf(os.Stderr, "producer error: %v\n", err)
			os.Exit(1)
		}
	default:
		fmt.Fprintf(os.Stderr, "invalid role %q (use collector|producer)\n", role)
		os.Exit(2)
	}
}

func runCollector(ctx context.Context, transport string, addr string, outputFile string, flushEvents int) error {
	sink, err := newFileSink(outputFile)
	if err != nil {
		return err
	}
	defer sink.Close()

	cfg := pulsebus.Config{
		Transport:       transport,
		Address:         addr,
		FlushInterval:   250 * time.Millisecond,
		FlushBytes:      256 * 1024,
		FlushEvents:     flushEvents,
		ReadBufferBytes: 256 * 1024,
		MaxPayloadBytes: 2 * 1024 * 1024,
		Sink:            sink,
	}

	server := pulsebus.NewServer(cfg)

	fmt.Printf("collector listening: transport=%s addr=%s out=%s\n", transport, addr, outputFile)

	return server.ListenAndServe(ctx)
}

func runProducer(ctx context.Context, transport string, addr string, producerID string, memoryProfile string, count int, interval time.Duration) error {
	client, err := pulseproto.New(ctx, pulseproto.Options{
		Transport:     transport,
		Address:       addr,
		MemoryProfile: pulseproto.MemoryProfile(memoryProfile),
		FlushEvents:   1,
		FlushInterval: 25 * time.Millisecond,
		FlushBytes:    1024,
	})
	if err != nil {
		return err
	}
	defer client.Close()

	snap := client.Metrics()
	fmt.Printf(
		"producer started: id=%s transport=%s addr=%s count=%d memory_profile=%s ring_bytes=%d ring_events=%d\n",
		producerID,
		transport,
		addr,
		count,
		snap.MemoryProfile,
		snap.RingMaxBytes,
		snap.RingMaxEvents,
	)

	for i := range count {
		event := ProducerEvent{
			ProducerID: producerID,
			Sequence:   i + 1,
			SentAtNS:   time.Now().UnixNano(),
			Message:    fmt.Sprintf("hello from %s #%d", producerID, i+1),
		}

		payload, err := msgpack.Marshal(event)
		if err != nil {
			return err
		}

		ok := client.Emit(pulseproto.Event{
			Version: pulseproto.Version1,
			Type:    typeProducerEvent,
			TimeNS:  event.SentAtNS,
			Payload: payload,
		})
		if !ok {
			return errors.New("emit dropped")
		}

		fmt.Printf("producer %s sent seq=%d\n", producerID, i+1)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}

	return nil
}
