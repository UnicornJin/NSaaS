//go:build darwin

package main

import (
	"fmt"
	"os/exec"
	"strings"

	"golang.org/x/sys/unix"
)

// readMemory returns (totalMB, availableMB) on darwin using sysctl + vm_stat.
func readMemory() (int64, int64, error) {
	total, err := unix.SysctlUint64("hw.memsize")
	if err != nil {
		return 0, 0, fmt.Errorf("sysctl hw.memsize: %w", err)
	}
	page := pageSize()

	out, err := exec.Command("vm_stat").Output()
	if err != nil {
		// Fall back to total memory when vm_stat is unavailable.
		return int64(total / (1024 * 1024)), int64(total / (1024 * 1024)), nil
	}
	var freePages int64
	for _, line := range strings.Split(string(out), "\n") {
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		name = strings.TrimSpace(name)
		switch name {
		case "Pages free", "Pages inactive", "Pages speculative", "Pages purgeable":
			fields := strings.Fields(strings.TrimSuffix(strings.TrimSpace(value), "."))
			if len(fields) == 0 {
				continue
			}
			pages, err := parseInt(fields[0])
			if err != nil {
				continue
			}
			freePages += pages
		}
	}
	availBytes := freePages * page
	if availBytes <= 0 || availBytes > int64(total) {
		availBytes = int64(total)
	}
	return int64(total / (1024 * 1024)), availBytes / (1024 * 1024), nil
}
