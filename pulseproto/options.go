package pulseproto

import (
	"errors"
	"strings"
	"time"
)

const DefaultSocketPath = "/run/pulse/pulsed.sock"

const (
	defaultFlushInterval = 250 * time.Millisecond
	defaultFlushBytes    = 256 * 1024
	defaultWriteTimeout  = 2 * time.Second
)

const (
	defaultRingMaxBytesLowMem          = 2 * 1024 * 1024
	defaultRingMaxEventsLowMem         = 1024
	defaultRingMaxBytesBalancedMem     = 8 * 1024 * 1024
	defaultRingMaxEventsBalancedMem    = 4096
	defaultRingMaxBytesHighThroughput  = 32 * 1024 * 1024
	defaultRingMaxEventsHighThroughput = 16384
)

const (
	autoRingMinBytes = 2 * 1024 * 1024
	autoRingMaxBytes = 64 * 1024 * 1024
	autoRingDivisor  = 256
	defaultRAMBytes  = 8 * 1024 * 1024 * 1024
)

var ErrInvalidMemoryProfile = errors.New("invalid memory profile")

type MemoryProfile string

const (
	LowMem         MemoryProfile = "low_mem"
	BalancedMem    MemoryProfile = "balanced_mem"
	HighThroughput MemoryProfile = "high_throughput"
	HighThroughPut MemoryProfile = HighThroughput
	Auto           MemoryProfile = "auto"
)

type Backoff struct {
	Min time.Duration
	Max time.Duration
}

type Options struct {
	Transport string
	Address   string

	// SocketPath is deprecated; use Address with TransportUnix.
	SocketPath string

	FlushInterval time.Duration
	FlushBytes    int
	FlushEvents   int

	// MemoryProfile controls default bounded-memory ring sizing.
	// Explicit RingMaxBytes/RingMaxEvents always take precedence.
	MemoryProfile MemoryProfile

	RingMaxBytes  int
	RingMaxEvents int

	ReconnectBackoff Backoff
	WriteTimeout     time.Duration
	MaxPayloadBytes  uint32

	ResolvedMemoryLimitBytes uint64
}

func (o Options) withDefaults() (Options, error) {
	if o.Transport == "" {
		o.Transport = TransportUnix
	} else {
		transport, err := NormaliseTransport(o.Transport)
		if err != nil {
			return o, err
		}

		o.Transport = transport
	}

	if o.MemoryProfile == "" {
		o.MemoryProfile = BalancedMem
	} else {
		profile, err := normalizeMemoryProfile(o.MemoryProfile)
		if err != nil {
			return o, err
		}

		o.MemoryProfile = profile
	}

	if o.Address == "" {
		if o.SocketPath != "" {
			o.Address = o.SocketPath
		} else if o.Transport == TransportTCP {
			o.Address = DefaultTCPAddress
		} else {
			o.Address = DefaultSocketPath
		}
	}

	if o.SocketPath == "" && o.Transport == TransportUnix {
		o.SocketPath = o.Address
	}

	if o.FlushInterval <= 0 {
		o.FlushInterval = defaultFlushInterval
	}

	if o.FlushBytes <= 0 {
		o.FlushBytes = defaultFlushBytes
	}

	if o.ReconnectBackoff.Min <= 0 {
		o.ReconnectBackoff.Min = 50 * time.Millisecond
	}

	if o.ReconnectBackoff.Max <= 0 {
		o.ReconnectBackoff.Max = time.Second
	}

	if o.WriteTimeout <= 0 {
		o.WriteTimeout = defaultWriteTimeout
	}

	o.RingMaxBytes, o.RingMaxEvents, o.ResolvedMemoryLimitBytes = resolveRingLimits(
		o.MemoryProfile, o.RingMaxBytes, o.RingMaxEvents,
	)

	return o, nil
}

func normalizeMemoryProfile(profile MemoryProfile) (MemoryProfile, error) {
	switch MemoryProfile(strings.ToLower(string(profile))) {
	case LowMem:
		return LowMem, nil
	case BalancedMem:
		return BalancedMem, nil
	case HighThroughput:
		return HighThroughput, nil
	case Auto:
		return Auto, nil
	default:
		return "", ErrInvalidMemoryProfile
	}
}

func resolveRingLimits(profile MemoryProfile, ringMaxBytes int, ringMaxEvents int) (int, int, uint64) {
	if ringMaxBytes > 0 && ringMaxEvents > 0 {
		return ringMaxBytes, ringMaxEvents, 0
	}

	var (
		defaultBytes  int
		defaultEvents int
		memoryLimit   uint64
	)

	switch profile {
	case LowMem:
		defaultBytes = defaultRingMaxBytesLowMem
		defaultEvents = defaultRingMaxEventsLowMem
	case HighThroughput:
		defaultBytes = defaultRingMaxBytesHighThroughput
		defaultEvents = defaultRingMaxEventsHighThroughput
	case Auto:
		memoryLimit = detectMemoryLimitBytes()
		if memoryLimit == 0 {
			memoryLimit = defaultRAMBytes
		}

		defaultBytes = min(max(int(memoryLimit/autoRingDivisor), autoRingMinBytes), autoRingMaxBytes)

		defaultEvents = min(max(defaultBytes/2048, 1024), 32768)
	default:
		defaultBytes = defaultRingMaxBytesBalancedMem
		defaultEvents = defaultRingMaxEventsBalancedMem
	}

	if ringMaxBytes <= 0 {
		ringMaxBytes = defaultBytes
	}

	if ringMaxEvents <= 0 {
		ringMaxEvents = defaultEvents
	}

	return ringMaxBytes, ringMaxEvents, memoryLimit
}
