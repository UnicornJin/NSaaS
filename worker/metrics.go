package main

import (
	"os/exec"
	"runtime"
	"strings"

	"golang.org/x/sys/unix"
)

// Metrics is the live capacity snapshot sent on every heartbeat.
type Metrics struct {
	CPUFree    int   `json:"cpu_free"`
	MemFreeMB  int64 `json:"mem_free_mb"`
	DiskFreeGB int64 `json:"disk_free_gb"`
}

// collectMetrics reports what the scheduler may still allocate on this node.
// reserve_cpu / reserve_mem_mb and the resources of slots this agent is already
// running are subtracted exactly once, here.
func collectMetrics(workDir string, reserveCPU int, reserveMemMB int64, usedCPU int, usedMemMB int64) (Metrics, error) {
	freeCPU := runtime.NumCPU() - reserveCPU - usedCPU
	if freeCPU < 0 {
		freeCPU = 0
	}

	_, availMB, err := readMemory()
	if err != nil {
		return Metrics{}, err
	}
	freeMem := availMB - reserveMemMB - usedMemMB
	if freeMem < 0 {
		freeMem = 0
	}

	freeDisk, err := diskFreeGB(workDir)
	if err != nil {
		return Metrics{}, err
	}
	return Metrics{CPUFree: freeCPU, MemFreeMB: freeMem, DiskFreeGB: freeDisk}, nil
}

func diskFreeGB(path string) (int64, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil {
		return 0, err
	}
	free := stat.Bavail * uint64(stat.Bsize)
	return int64(free / (1024 * 1024 * 1024)), nil
}

// pageSize returns the VM page size used by vm_stat on darwin.
func pageSize() int64 {
	if out, err := exec.Command("sysctl", "-n", "hw.pagesize").Output(); err == nil {
		if v, err := parseInt(strings.TrimSpace(string(out))); err == nil && v > 0 {
			return v
		}
	}
	return 4096
}

func parseInt(s string) (int64, error) {
	var v int64
	var neg bool
	for i := 0; i < len(s); i++ {
		c := s[i]
		if i == 0 && c == '-' {
			neg = true
			continue
		}
		if c < '0' || c > '9' {
			return 0, errNotNumber
		}
		v = v*10 + int64(c-'0')
	}
	if neg {
		v = -v
	}
	return v, nil
}

var errNotNumber = &parseError{"not a number"}

type parseError struct{ msg string }

func (e *parseError) Error() string { return e.msg }
