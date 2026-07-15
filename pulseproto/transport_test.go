package pulseproto

import "testing"

func TestNormaliseTransport(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		input     string
		want      string
		wantError bool
	}{
		{name: "default", input: "", want: TransportUnix},
		{name: "unix", input: "unix", want: TransportUnix},
		{name: "tcp", input: "tcp", want: TransportTCP},
		{name: "quic", input: "quic", want: TransportQUIC},
		{name: "invalid", input: "udp", wantError: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := NormaliseTransport(tt.input)
			if tt.wantError {
				if err == nil {
					t.Fatalf("expected error for %q", tt.input)
				}

				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if got != tt.want {
				t.Fatalf("expected %q got %q", tt.want, got)
			}
		})
	}
}
