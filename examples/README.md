# Examples

## Protocol Roundtrip

`examples/protocol_roundtrip` shows a concrete Pulse protocol client and server.

- Client sends three arbitrary structs (`DeployEvent`, `HealthEvent`, `MetricEvent`)
- Server decodes each struct and sends an `AckEvent` back
- Uses Pulse framing (`pulseproto.AppendFrame` / `pulseproto.DecodeFrame`)

Run with TCP:

```sh
go run ./examples/protocol_roundtrip -role server -transport tcp -addr 127.0.0.1:9753
go run ./examples/protocol_roundtrip -role client -transport tcp -addr 127.0.0.1:9753
```

Run with Unix socket:

```sh
go run ./examples/protocol_roundtrip -role server -transport unix -addr /tmp/pulse-example.sock
go run ./examples/protocol_roundtrip -role client -transport unix -addr /tmp/pulse-example.sock
```

Note: `quic` is currently a placeholder and returns `ErrUnsupportedTransport`.

## Bus File Sink (Multi-Producer, Single-Collector)

`examples/bus_file_sink` demonstrates Pulse bus fan-in with a custom sink.

- Collector runs `pulsebus` server
- Sink writes received events to a log file
- Multiple producer processes emit concurrently to one collector

Start collector:

```sh
go run ./examples/bus_file_sink -role collector -transport tcp -addr 127.0.0.1:9753 -out ./pulse-events.log
```

Start two producers in separate terminals:

```sh
go run ./examples/bus_file_sink -role producer -transport tcp -addr 127.0.0.1:9753 -producer-id producer-a -count 10
go run ./examples/bus_file_sink -role producer -transport tcp -addr 127.0.0.1:9753 -producer-id producer-b -count 10
```

Try a different producer memory profile:

```sh
go run ./examples/bus_file_sink -role producer -transport tcp -addr 127.0.0.1:9753 -producer-id producer-c -memory-profile high_throughput -count 10
```

Inspect sink output:

```sh
tail -f ./pulse-events.log
```

## Bus Forwarder (Collector -> Downstream)

`examples/bus_forwarder` demonstrates `Forwarder` via an adapter to `Sink`.

- `Sink`: low-level hook (`WriteBatch(ctx, frames)`) for direct batch handling.
- `Forwarder`: convenience abstraction (`Send(ctx, batch)`) with batch metadata.
- In `pulsebus.Config`, if `Forwarder` is set, it is automatically wrapped by `ForwarderSink` and used as the collector sink.

Start downstream HTTP receiver:

```sh
go run ./examples/bus_forwarder -role downstream
```

Start collector that forwards to downstream:

```sh
go run ./examples/bus_forwarder -role collector -transport tcp -addr 127.0.0.1:9753 -collector-to http://127.0.0.1:9801/ingest
```

Start one or more producers:

```sh
go run ./examples/bus_forwarder -role producer -transport tcp -addr 127.0.0.1:9753 -producer-id producer-a -count 10
go run ./examples/bus_forwarder -role producer -transport tcp -addr 127.0.0.1:9753 -producer-id producer-b -count 10
```

Producer memory profile options:

- `low_mem`
- `balanced_mem` (default)
- `high_throughput`
- `auto`
