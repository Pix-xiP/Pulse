package pulseproto

import "testing"

func TestOptionsWithDefaultsProfiles(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		in            Options
		wantProfile   MemoryProfile
		wantMinBytes  int
		wantMinEvents int
	}{
		{
			name:          "default balanced",
			in:            Options{},
			wantProfile:   BalancedMem,
			wantMinBytes:  defaultRingMaxBytesBalancedMem,
			wantMinEvents: defaultRingMaxEventsBalancedMem,
		},
		{
			name:          "low mem",
			in:            Options{MemoryProfile: LowMem},
			wantProfile:   LowMem,
			wantMinBytes:  defaultRingMaxBytesLowMem,
			wantMinEvents: defaultRingMaxEventsLowMem,
		},
		{
			name:          "high throughput",
			in:            Options{MemoryProfile: HighThroughput},
			wantProfile:   HighThroughput,
			wantMinBytes:  defaultRingMaxBytesHighThroughput,
			wantMinEvents: defaultRingMaxEventsHighThroughput,
		},
		{
			name:          "auto",
			in:            Options{MemoryProfile: Auto},
			wantProfile:   Auto,
			wantMinBytes:  autoRingMinBytes,
			wantMinEvents: 1024,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out, err := tt.in.withDefaults()
			if err != nil {
				t.Fatalf("withDefaults returned error: %v", err)
			}

			if out.MemoryProfile != tt.wantProfile {
				t.Fatalf("expected profile %q got %q", tt.wantProfile, out.MemoryProfile)
			}

			if out.RingMaxBytes < tt.wantMinBytes {
				t.Fatalf("expected ring bytes >= %d got %d", tt.wantMinBytes, out.RingMaxBytes)
			}

			if out.RingMaxEvents < tt.wantMinEvents {
				t.Fatalf("expected ring events >= %d got %d", tt.wantMinEvents, out.RingMaxEvents)
			}
		})
	}
}

func TestOptionsWithDefaultsExplicitRingLimits(t *testing.T) {
	t.Parallel()

	out, err := Options{
		MemoryProfile: HighThroughput,
		RingMaxBytes:  12345,
		RingMaxEvents: 678,
	}.withDefaults()
	if err != nil {
		t.Fatalf("withDefaults returned error: %v", err)
	}

	if out.RingMaxBytes != 12345 {
		t.Fatalf("expected RingMaxBytes 12345 got %d", out.RingMaxBytes)
	}

	if out.RingMaxEvents != 678 {
		t.Fatalf("expected RingMaxEvents 678 got %d", out.RingMaxEvents)
	}
}

func TestOptionsWithDefaultsInvalidMemoryProfile(t *testing.T) {
	t.Parallel()

	_, err := Options{MemoryProfile: "bad_profile"}.withDefaults()
	if err == nil {
		t.Fatal("expected error for invalid memory profile")
	}
}
