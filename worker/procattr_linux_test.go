//go:build linux

package main

import (
	"syscall"
	"testing"
)

// On Linux the kernel must also kill the child if the worker itself dies
// (SIGKILL, OOM, panic) — otherwise orphaned simulators leak ports and CPUs.
func TestSysProcAttrSetsParentDeathSignal(t *testing.T) {
	attr := sysProcAttr()
	if attr.Pdeathsig != syscall.SIGKILL {
		t.Fatalf("Pdeathsig = %v, want SIGKILL", attr.Pdeathsig)
	}
}
