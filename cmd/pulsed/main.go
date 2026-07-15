package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pix-xip/pulse/pulsebus"
)

func main() {
	var (
		transport      string
		address        string
		socketPath     string
		flushEvery     time.Duration
		flushBytes     int
		flushEvents    int
		readBuffer     int
		maxPayload     uint
		maxConnections int
		ingressQueue   int
		sinkQueue      int
	)

	flag.StringVar(&transport, "transport", "unix", "Listener transport: unix, tcp, quic")
	flag.StringVar(&address, "addr", pulsebus.DefaultSocketPath, "Listener address (unix path or host:port)")
	flag.StringVar(&socketPath, "socket", "", "Deprecated: Unix socket path (overrides addr when set)")
	flag.DurationVar(&flushEvery, "flush-interval", 250*time.Millisecond, "Flush interval")
	flag.IntVar(&flushBytes, "flush-bytes", 256*1024, "Flush bytes threshold")
	flag.IntVar(&flushEvents, "flush-events", 0, "Flush events threshold (0 disables)")
	flag.IntVar(&readBuffer, "read-buffer", 256*1024, "Per-connection read buffer size")
	flag.UintVar(&maxPayload, "max-payload", 2*1024*1024, "Max payload bytes")
	flag.IntVar(&maxConnections, "max-connections", 256, "Maximum concurrent collector connections")
	flag.IntVar(&ingressQueue, "ingress-queue-bytes", 0, "Decoded-frame queue capacity in bytes (0 uses default)")
	flag.IntVar(&sinkQueue, "sink-queue-bytes", 0, "Pending sink-batch queue capacity in bytes (0 uses default)")
	flag.Parse()

	cfg := pulsebus.Config{
		Transport:         transport,
		Address:           address,
		SocketPath:        socketPath,
		FlushInterval:     flushEvery,
		FlushBytes:        flushBytes,
		FlushEvents:       flushEvents,
		ReadBufferBytes:   readBuffer,
		MaxPayloadBytes:   uint32(maxPayload),
		MaxConnections:    maxConnections,
		IngressQueueBytes: ingressQueue,
		SinkQueueBytes:    sinkQueue,
	}

	srv := pulsebus.NewServer(cfg)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := srv.ListenAndServe(ctx); err != nil {
		log.Fatal(err)
	}
}
