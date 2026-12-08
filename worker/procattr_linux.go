//go:build linux

package main

import "syscall"

// sysProcAttr isolates the child in its own process group and asks the kernel
// to SIGKILL it if this worker process dies — even when the worker itself is
// SIGKILLed and never gets a chance to clean up.
func sysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{
		Setpgid:   true,
		Pdeathsig: syscall.SIGKILL,
	}
}
