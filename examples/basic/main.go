package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"time"

	"github.com/pix-xip/pulse/pulseproto"
)

type Foo struct {
	Text string `json:"text"`
}

const fooType pulseproto.Type = 1

func main() {
	addr := "./foo.sock"

	go func() {
		if err := server(addr); err != nil {
			fmt.Println("server error", err)
		}
	}()

	time.Sleep(time.Second * 1)

	go func() {
		if err := client(addr, "Client 1 text herer"); err != nil {
			fmt.Println("client error", err)
		}
	}()

	go func() {
		if err := client(addr, "Client 2 text therer"); err != nil {
			fmt.Println("client error", err)
		}
	}()

	fmt.Println("Press CTRL+C to close")

	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt)
	<-ch
}

func client(addr, text string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	c, err := pulseproto.New(ctx, pulseproto.Options{
		Transport:     pulseproto.TransportUnix,
		Address:       addr,
		MemoryProfile: pulseproto.BalancedMem,
		FlushInterval: 10 * time.Millisecond,
		FlushEvents:   1,
		FlushBytes:    1,
	})
	if err != nil {
		return err
	}
	defer c.Close()

	payload, err := json.Marshal(&Foo{Text: text})
	if err != nil {
		return err
	}

	ok := c.Emit(pulseproto.Event{
		Version: pulseproto.Version1,
		Type:    fooType,
		TimeNS:  time.Now().UnixNano(),
		Payload: payload,
	})

	fmt.Println("client sending", text)

	if !ok {
		return errors.New("emit dropped")
	}

	return nil
}

func server(addr string) error {
	if err := os.Remove(addr); err != nil && !os.IsNotExist(err) {
		return err
	}

	l := net.ListenConfig{}

	ln, err := l.Listen(context.Background(), pulseproto.TransportUnix, addr)
	if err != nil {
		return err
	}
	defer ln.Close()
	defer os.Remove(addr)

	for {
		conn, err := ln.Accept()
		if err != nil {
			return err
		}

		fmt.Println("server accepted connection from", conn.RemoteAddr().String())

		go handleConn(conn)
	}
}

func handleConn(conn net.Conn) {
	defer conn.Close()

	buf := make([]byte, 0, 64*1024)
	tmp := make([]byte, 32*1024)

	fmt.Println("handling connection")

	for {
		n, err := conn.Read(tmp)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				fmt.Println("error reading from conn", err)
			}

			return
		}

		if n > 0 {
			buf = append(buf, tmp[:n]...)
		}

		for len(buf) > 0 {
			frame, consumed, derr := pulseproto.DecodeFrame(buf, 2*1024*1024)
			fmt.Println("Frame:", frame)

			if errors.Is(derr, pulseproto.ErrNeedMore) {
				break
			}

			if derr != nil {
				panic(derr)
			}

			if fooType != frame.Type {
				fmt.Println("ignoring frame with type", frame.Type)
				break
			} else {
				var f Foo

				if err := json.Unmarshal(frame.Payload, &f); err != nil {
					fmt.Println("error decoding payload:", err)
					break
				}

				fmt.Println("recv:", f.Text)
			}

			buf = buf[consumed:]
		}

		if err != nil {
			break
		}
	}
}
