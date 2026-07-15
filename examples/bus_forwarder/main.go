package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/pix-xip/pulse/pulsebus"
	"github.com/pix-xip/pulse/pulseproto"
)

const typeForwarderEvent pulseproto.Type = 400

type ProducerEvent struct {
	ProducerID string
	Sequence   int
	SentAtNS   int64
	Message    string
}

type deliveredEvent struct {
	Type     pulseproto.Type `json:"type"`
	Version  uint16          `json:"version"`
	TimeNS   int64           `json:"time_ns"`
	Producer string          `json:"producer,omitempty"`
	Sequence int             `json:"sequence,omitempty"`
	Message  string          `json:"message,omitempty"`
	RawBytes int             `json:"raw_bytes"`
}

type deliveredBatch struct {
	Frames    int              `json:"frames"`
	Bytes     int              `json:"bytes"`
	StartTime time.Time        `json:"start_time"`
	EndTime   time.Time        `json:"end_time"`
	Events    []deliveredEvent `json:"events"`
}

type httpForwarder struct {
	client     *http.Client
	downstream string
}

func (f *httpForwarder) Send(ctx context.Context, batch pulsebus.Batch) error {
	out := deliveredBatch{
		Frames:    len(batch.Frames),
		Bytes:     batch.Bytes,
		StartTime: batch.StartTime,
		EndTime:   batch.EndTime,
		Events:    make([]deliveredEvent, 0, len(batch.Frames)),
	}

	for _, frame := range batch.Frames {
		ev := deliveredEvent{
			Type:     frame.Type,
			Version:  frame.Version,
			TimeNS:   frame.TimeNS,
			RawBytes: len(frame.Payload),
		}

		if frame.Type == typeForwarderEvent {
			var decoded ProducerEvent
			if err := msgpack.Unmarshal(frame.Payload, &decoded); err == nil {
				ev.Producer = decoded.ProducerID
				ev.Sequence = decoded.Sequence
				ev.Message = decoded.Message
			}
		}

		out.Events = append(out.Events, ev)
	}

	body, err := json.Marshal(out)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.downstream, bytes.NewReader(body))
	if err != nil {
		return err
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := f.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		return fmt.Errorf("downstream status: %s", resp.Status)
	}

	return nil
}

func (f *httpForwarder) Close() error {
	return nil
}

func main() {
	var (
		role       string
		transport  string
		addr       string
		collector  string
		producerID string
		memProfile string
		count      int
		interval   time.Duration
	)

	flag.StringVar(&role, "role", "downstream", "Role: downstream, collector, or producer")
	flag.StringVar(&transport, "transport", pulseproto.TransportTCP, "Transport for collector/producer: unix or tcp")
	flag.StringVar(&addr, "addr", pulseproto.DefaultTCPAddress, "Collector address: socket path for unix, host:port for tcp")
	flag.StringVar(&collector, "collector-to", "http://127.0.0.1:9801/ingest", "Downstream URL for collector forwarder")
	flag.StringVar(&producerID, "producer-id", "producer-a", "Producer identity")
	flag.StringVar(&memProfile, "memory-profile", string(pulseproto.BalancedMem), "Producer memory profile: low_mem, balanced_mem, high_throughput, auto")
	flag.IntVar(&count, "count", 10, "Number of events to emit")
	flag.DurationVar(&interval, "interval", 100*time.Millisecond, "Delay between emitted events")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	switch role {
	case "downstream":
		if err := runDownstream(ctx); err != nil && !errors.Is(err, context.Canceled) {
			fmt.Fprintf(os.Stderr, "downstream error: %v\n", err)
			os.Exit(1)
		}
	case "collector":
		if err := runCollector(ctx, transport, addr, collector); err != nil && !errors.Is(err, context.Canceled) {
			fmt.Fprintf(os.Stderr, "collector error: %v\n", err)
			os.Exit(1)
		}
	case "producer":
		if err := runProducer(ctx, transport, addr, producerID, memProfile, count, interval); err != nil && !errors.Is(err, context.Canceled) {
			fmt.Fprintf(os.Stderr, "producer error: %v\n", err)
			os.Exit(1)
		}
	default:
		fmt.Fprintf(os.Stderr, "invalid role %q (use downstream|collector|producer)\n", role)
		os.Exit(2)
	}
}

func runDownstream(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/ingest", func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()

		var batch deliveredBatch
		if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		fmt.Printf("downstream recv batch: frames=%d bytes=%d\n", batch.Frames, batch.Bytes)

		for _, ev := range batch.Events {
			fmt.Printf("  event type=%d producer=%s seq=%d msg=%q raw_bytes=%d\n", ev.Type, ev.Producer, ev.Sequence, ev.Message, ev.RawBytes)
		}

		w.WriteHeader(http.StatusNoContent)
	})

	server := &http.Server{
		Addr:    "127.0.0.1:9801",
		Handler: mux,
	}

	go func() {
		<-ctx.Done()

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		_ = server.Shutdown(shutdownCtx)
	}()

	fmt.Println("downstream listening: http://127.0.0.1:9801/ingest")

	err := server.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}

	return err
}

func runCollector(ctx context.Context, transport string, addr string, downstreamURL string) error {
	fwd := &httpForwarder{
		client:     &http.Client{Timeout: 3 * time.Second},
		downstream: downstreamURL,
	}

	cfg := pulsebus.Config{
		Transport:       transport,
		Address:         addr,
		FlushInterval:   250 * time.Millisecond,
		FlushBytes:      256 * 1024,
		FlushEvents:     1,
		ReadBufferBytes: 256 * 1024,
		MaxPayloadBytes: 2 * 1024 * 1024,
		Forwarder:       fwd,
	}

	server := pulsebus.NewServer(cfg)

	fmt.Printf("collector listening: transport=%s addr=%s forwarding_to=%s\n", transport, addr, downstreamURL)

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
			Message:    fmt.Sprintf("forward me from %s #%d", producerID, i+1),
		}

		payload, err := msgpack.Marshal(event)
		if err != nil {
			return err
		}

		ok := client.Emit(pulseproto.Event{
			Version: pulseproto.Version1,
			Type:    typeForwarderEvent,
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
