package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/pix-xip/pulse/pulseproto"
)

const (
	typeDeployEvent pulseproto.Type = 100
	typeHealthEvent pulseproto.Type = 101
	typeMetricEvent pulseproto.Type = 102
	typeAckEvent    pulseproto.Type = 200
)

type DeployEvent struct {
	Service string
	Version string
	Region  string
}

type HealthEvent struct {
	Host      string
	Healthy   bool
	CheckedAt int64
}

type MetricEvent struct {
	Name  string
	Value float64
	Unit  string
}

type AckEvent struct {
	ReceivedType pulseproto.Type
	Message      string
}

func main() {
	var (
		role      string
		transport string
		addr      string
	)

	flag.StringVar(&role, "role", "server", "Role: server or client")
	flag.StringVar(&transport, "transport", pulseproto.TransportTCP, "Transport: unix or tcp")
	flag.StringVar(&addr, "addr", pulseproto.DefaultTCPAddress, "Address: socket path for unix, host:port for tcp")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	switch role {
	case "server":
		if err := runServer(ctx, transport, addr); err != nil && !errors.Is(err, context.Canceled) {
			fmt.Fprintf(os.Stderr, "server error: %v\n", err)
			return
		}
	case "client":
		if err := runClient(ctx, transport, addr); err != nil {
			fmt.Fprintf(os.Stderr, "client error: %v\n", err)
			return
		}
	default:
		fmt.Fprintf(os.Stderr, "invalid role %q (use server|client)\n", role)
		return
	}
}

func runServer(ctx context.Context, transport string, addr string) error {
	normalizedTransport, err := pulseproto.NormaliseTransport(transport)
	if err != nil {
		return err
	}

	if normalizedTransport == pulseproto.TransportQUIC {
		return pulseproto.ErrUnsupportedTransport
	}

	if normalizedTransport == pulseproto.TransportUnix {
		if err := os.Remove(addr); err != nil && !os.IsNotExist(err) {
			return err
		}
	}

	listener := net.ListenConfig{}

	ln, err := listener.Listen(context.Background(), normalizedTransport, addr)
	if err != nil {
		return err
	}

	defer ln.Close()

	fmt.Printf("server listening: transport=%s addr=%s\n", normalizedTransport, addr)

	go func() {
		<-ctx.Done()

		_ = ln.Close()
	}()

	conn, err := ln.Accept()
	if err != nil {
		return err
	}

	defer conn.Close()

	fmt.Printf("server accepted connection from %s\n", conn.RemoteAddr())

	return handleConn(ctx, conn)
}

func handleConn(ctx context.Context, conn net.Conn) error {
	readBuf := make([]byte, 0, 64*1024)
	tmp := make([]byte, 32*1024)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		n, err := conn.Read(tmp)
		if n > 0 {
			readBuf = append(readBuf, tmp[:n]...)
		}

		for len(readBuf) > 0 {
			frame, consumed, decErr := pulseproto.DecodeFrame(readBuf, 2*1024*1024)

			if errors.Is(decErr, pulseproto.ErrNeedMore) {
				break
			}

			if decErr != nil {
				return decErr
			}

			if handleErr := handleFrame(conn, frame); handleErr != nil {
				return handleErr
			}

			readBuf = readBuf[consumed:]
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}

			return err
		}
	}
}

func handleFrame(conn net.Conn, frame pulseproto.Frame) error {
	switch frame.Type {
	case typeDeployEvent:
		var event DeployEvent
		if err := msgpack.Unmarshal(frame.Payload, &event); err != nil {
			return err
		}

		fmt.Printf("server recv DeployEvent: service=%s version=%s region=%s\n", event.Service, event.Version, event.Region)
	case typeHealthEvent:
		var event HealthEvent
		if err := msgpack.Unmarshal(frame.Payload, &event); err != nil {
			return err
		}

		fmt.Printf("server recv HealthEvent: host=%s healthy=%v checked_at=%d\n", event.Host, event.Healthy, event.CheckedAt)
	case typeMetricEvent:
		var event MetricEvent
		if err := msgpack.Unmarshal(frame.Payload, &event); err != nil {
			return err
		}

		fmt.Printf("server recv MetricEvent: name=%s value=%.2f unit=%s\n", event.Name, event.Value, event.Unit)
	default:
		fmt.Printf("server recv unknown type=%d payload_bytes=%d\n", frame.Type, len(frame.Payload))
	}

	ackPayload, err := msgpack.Marshal(AckEvent{
		ReceivedType: frame.Type,
		Message:      "received",
	})
	if err != nil {
		return err
	}

	ackFrame := pulseproto.AppendFrame(nil, pulseproto.Event{
		Version: pulseproto.Version1,
		Type:    typeAckEvent,
		TimeNS:  time.Now().UnixNano(),
		Payload: ackPayload,
	})
	_, err = conn.Write(ackFrame)

	return err
}

func runClient(_ context.Context, transport string, addr string) error {
	normalizedTransport, err := pulseproto.NormaliseTransport(transport)
	if err != nil {
		return err
	}

	if normalizedTransport == pulseproto.TransportQUIC {
		return pulseproto.ErrUnsupportedTransport
	}

	dialer := net.Dialer{}

	conn, err := dialer.Dial(normalizedTransport, addr)
	if err != nil {
		return err
	}

	defer conn.Close()

	fmt.Printf("client connected: transport=%s addr=%s\n", normalizedTransport, addr)

	events := []pulseproto.Event{
		mustBuildEvent(typeDeployEvent, DeployEvent{
			Service: "auth-service",
			Version: "2026.02.23",
			Region:  "us-east-1",
		}),
		mustBuildEvent(typeHealthEvent, HealthEvent{
			Host:      "worker-a",
			Healthy:   true,
			CheckedAt: time.Now().UnixNano(),
		}),
		mustBuildEvent(typeMetricEvent, MetricEvent{
			Name:  "queue_depth",
			Value: 42.5,
			Unit:  "items",
		}),
	}

	for _, e := range events {
		frame := pulseproto.AppendFrame(nil, e)
		if _, err := conn.Write(frame); err != nil {
			return err
		}

		fmt.Printf("client sent type=%d payload_bytes=%d\n", e.Type, len(e.Payload))

		ack, err := readOneFrame(conn)
		if err != nil {
			return err
		}

		if ack.Type != typeAckEvent {
			return fmt.Errorf("expected ack type=%d got=%d", typeAckEvent, ack.Type)
		}

		var decodedAck AckEvent
		if err := msgpack.Unmarshal(ack.Payload, &decodedAck); err != nil {
			return err
		}

		fmt.Printf("client recv ack for type=%d message=%q\n", decodedAck.ReceivedType, decodedAck.Message)
	}

	return nil
}

func readOneFrame(conn net.Conn) (pulseproto.Frame, error) {
	buf := make([]byte, 0, 32*1024)

	tmp := make([]byte, 8*1024)

	for {
		n, err := conn.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)

			frame, _, decErr := pulseproto.DecodeFrame(buf, 2*1024*1024)
			if decErr == nil {
				return frame, nil
			}

			if errors.Is(decErr, pulseproto.ErrNeedMore) {
				continue
			}

			return pulseproto.Frame{}, decErr
		}

		if err != nil {
			return pulseproto.Frame{}, err
		}
	}
}

func mustBuildEvent(eventType pulseproto.Type, payload any) pulseproto.Event {
	encoded, err := msgpack.Marshal(payload)
	if err != nil {
		panic(err)
	}

	return pulseproto.Event{
		Version: pulseproto.Version1,
		Type:    eventType,
		TimeNS:  time.Now().UnixNano(),
		Payload: encoded,
	}
}
