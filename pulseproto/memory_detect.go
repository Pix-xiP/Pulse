package pulseproto

import (
	"os"
	"strconv"
	"strings"
)

func detectMemoryLimitBytes() uint64 {
	if limit := readUintFile("/sys/fs/cgroup/memory.max"); limit > 0 && limit < (1<<62) {
		return limit
	}

	if limit := readUintFile("/sys/fs/cgroup/memory/memory.limit_in_bytes"); limit > 0 && limit < (1<<62) {
		return limit
	}

	return osTotalMemoryBytes()
}

func readUintFile(path string) uint64 {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}

	s := strings.TrimSpace(string(b))
	if s == "" || s == "max" {
		return 0
	}

	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0
	}

	return v
}
