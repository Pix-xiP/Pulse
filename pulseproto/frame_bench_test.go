package pulseproto

import (
	"testing"
	"time"
)

func benchmarkPayload(size int) []byte {
	payload := make([]byte, size)
	for i := range size {
		payload[i] = byte(i)
	}

	return payload
}

func BenchmarkAppendFrame(b *testing.B) {
	b.ReportAllocs()

	for _, size := range []int{64, 512, 4 * 1024, 64 * 1024} {
		payload := benchmarkPayload(size)
		e := Event{
			Version: Version1,
			Type:    1,
			TimeNS:  time.Now().UnixNano(),
			Payload: payload,
		}

		b.Run("size_"+itoa(size), func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_ = AppendFrame(nil, e)
			}
		})
	}
}

func BenchmarkDecodeFrame(b *testing.B) {
	b.ReportAllocs()

	for _, size := range []int{64, 512, 4 * 1024, 64 * 1024} {
		payload := benchmarkPayload(size)
		frame := AppendFrame(nil, Event{
			Version: Version1,
			Type:    1,
			TimeNS:  time.Now().UnixNano(),
			Payload: payload,
		})

		b.Run("size_"+itoa(size), func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_, _, err := DecodeFrame(frame, 0)
				if err != nil {
					b.Fatalf("decode failed: %v", err)
				}
			}
		})
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}

	var tmp [20]byte

	i := len(tmp)
	for n > 0 {
		i--
		tmp[i] = byte('0' + (n % 10))
		n /= 10
	}

	return string(tmp[i:])
}
