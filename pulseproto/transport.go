package pulseproto

import (
	"errors"
	"strings"
)

const (
	TransportUnix = "unix"
	TransportTCP  = "tcp"
	TransportQUIC = "quic"
)

const DefaultTCPAddress = "127.0.0.1:9753"

var ErrUnsupportedTransport = errors.New("unsupported transport")

func NormaliseTransport(transport string) (string, error) {
	if transport == "" {
		return TransportUnix, nil
	}

	switch strings.ToLower(transport) {
	case TransportUnix:
		return TransportUnix, nil
	case TransportTCP:
		return TransportTCP, nil
	case TransportQUIC:
		return TransportQUIC, nil
	default:
		return "", ErrUnsupportedTransport
	}
}
