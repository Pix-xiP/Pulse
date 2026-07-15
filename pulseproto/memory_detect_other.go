//go:build !linux

package pulseproto

func osTotalMemoryBytes() uint64 {
	return 0
}
