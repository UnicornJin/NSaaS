package main

import (
	"os/exec"
	"runtime"
	"strings"
)

// detectLibcSig returns the value stored in nodes.libc_sig so the scheduler can
// only share build artifacts between compatible hosts.
func detectLibcSig() string {
	if runtime.GOOS != "linux" {
		return "darwin"
	}
	out, err := exec.Command("ldd", "--version").CombinedOutput()
	if err != nil && len(out) == 0 {
		return "linux-unknown"
	}
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		version := fields[len(fields)-1]
		if strings.Count(version, ".") >= 1 {
			return "glibc-" + version
		}
	}
	return "linux-unknown"
}
