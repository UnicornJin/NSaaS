//go:build darwin

package main

import "syscall"

// sysProcAttr isolates the child in its own process group so cancellation can
// SIGKILL the whole tree. Darwin has no parent-death signal equivalent, so the
// worker's own shutdown path (killAll + process-group kill) is the guard rail.
func sysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true}
}
