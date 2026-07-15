# Pulse

High-throughput event transport and local aggregation bus for Go.

- `pulseproto`: producer/consumer protocol primitives and client transport.
- `pulsebus`: multi-producer collector with batching and forwarding hooks.

## Quick Start

Build and run the collector:

```sh
go build -o pulsed ./cmd/pulsed
./pulsed
```

Select transport and address:

```sh
./pulsed -transport unix -addr /run/pulse/pulsed.sock
./pulsed -transport tcp -addr 127.0.0.1:9753
```

Use the producer client library in your binaries:

```go
client, err := pulseproto.New(ctx, pulseproto.Options{})
if err != nil {
	// handle
}
_ = client.Emit(pulseproto.Event{Version: 1, Type: 1, TimeNS: time.Now().UnixNano(), Payload: payload})
```

Client transport selection:

```go
opts := pulseproto.Options{
    Transport: pulseproto.TransportTCP,
    Address:   "127.0.0.1:9753",
    MemoryProfile: pulseproto.BalancedMem,
}
client, err := pulseproto.New(ctx, opts)
```

Memory profiles:

- `pulseproto.LowMem`
- `pulseproto.BalancedMem`
- `pulseproto.HighThroughput` (alias `pulseproto.HighThroughPut`)
- `pulseproto.Auto` (uses detected runtime memory limit, clamped to safe bounds)

Notes:

- Explicit `RingMaxBytes` / `RingMaxEvents` override profile defaults.
- `client.Metrics()` includes resolved `RingMaxBytes`, `RingMaxEvents`, `MemoryProfile`, and `MemoryLimitBytes`.

Collector defaults to 256 concurrent connections. Additional connections are closed immediately and counted in `ConnectionsRejected`. Unix collectors hold an adjacent `.lock` file and refuse to replace a live or unverifiable socket; only a confirmed stale socket is removed. Sink write failures drop that batch and are reported through `SinkWriteErrors` and `EventsDroppedSink`.

## Benchmarks

Run protocol microbenchmarks:

```sh
go test ./pulseproto -bench . -benchmem
```

## Examples

See `examples/README.md` for runnable client/server protocol demos.

## Darwin (macOS)

On macOS, `/run` may not exist. Use a local socket path:

```sh
./pulsed -socket ./pulsed.sock
```
