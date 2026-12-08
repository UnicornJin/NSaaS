package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// runningSlot tracks one live slot process while it executes.
type runningSlot struct {
	SlotID string
	Cores  int
	MemMB  int64
	PID    int

	abort chan string
	done  chan struct{}
}

// handleStart writes the RunPlan workspace, launches the process in its own
// process group and reports the outcome back to the control plane.
func (a *Agent) handleStart(ctx context.Context, payload StartSlotPayload) {
	plan := payload.RunPlan

	// Build phase first: the slot cannot start until the workspace holds a
	// compiled binary for this tree hash.
	workspace := ""
	if len(payload.BuildPlan.CompileCmd) > 0 {
		a.sendEvent(SlotEvent{SlotID: payload.SlotID, State: "BUILDING"})
		ws, err := a.prepareWorkspace(ctx, payload.SlotID, payload.BuildPlan, payload.SnapshotPath)
		if err != nil {
			a.failSlot(payload.SlotID, "build failed: "+err.Error())
			return
		}
		workspace = ws
	}

	slotDir := filepath.Join(a.cfg.WorkDir, "slots", payload.SlotID)
	if err := os.MkdirAll(slotDir, 0o755); err != nil {
		a.failSlot(payload.SlotID, "cannot create slot dir: "+err.Error())
		return
	}

	for name, content := range plan.FilesToWrite {
		full, err := safeJoin(slotDir, name)
		if err != nil {
			a.failSlot(payload.SlotID, "unsafe files_to_write path: "+err.Error())
			return
		}
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			a.failSlot(payload.SlotID, "cannot create file dir: "+err.Error())
			return
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			a.failSlot(payload.SlotID, "cannot write "+name+": "+err.Error())
			return
		}
	}

	if len(plan.Argv) == 0 {
		a.failSlot(payload.SlotID, "run_plan.argv is empty")
		return
	}
	argv := make([]string, len(plan.Argv))
	for i, arg := range plan.Argv {
		argv[i] = substitute(arg, slotDir, workspace)
	}
	cwd := substitute(plan.Cwd, slotDir, workspace)
	if cwd == "" {
		cwd = slotDir
	}
	if _, err := os.Stat(cwd); err != nil {
		cwd = slotDir
	}

	stdoutPath := filepath.Join(slotDir, "stdout.log")
	stderrPath := filepath.Join(slotDir, "stderr.log")
	stdout, err := os.Create(stdoutPath)
	if err != nil {
		a.failSlot(payload.SlotID, "cannot open stdout.log: "+err.Error())
		return
	}
	defer stdout.Close()
	stderr, err := os.Create(stderrPath)
	if err != nil {
		a.failSlot(payload.SlotID, "cannot open stderr.log: "+err.Error())
		return
	}
	defer stderr.Close()

	env := os.Environ()
	for k, v := range plan.Env {
		env = append(env, k+"="+substitute(v, slotDir, workspace))
	}
	env = append(env,
		"NSAAS_SLOT_DIR="+slotDir,
		"NSAAS_SLOT_ID="+payload.SlotID,
		"NSAAS_GROUP_ID="+payload.GroupID,
		"NSAAS_LEASE_ID="+payload.LeaseID,
		"NSAAS_WORKSPACE="+workspace,
	)

	cmd := exec.Command(argv[0], argv[1:]...) //nolint:gosec // argv comes from the adapter's RunPlan
	cmd.Dir = cwd
	cmd.Env = env
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	// Process-group isolation invariant (plus Pdeathsig on Linux) so a
	// cancel/timeout, or the worker dying, can never leak children.
	cmd.SysProcAttr = sysProcAttr()

	lease := a.takeLease(payload.LeaseID)
	slot := &runningSlot{
		SlotID: payload.SlotID,
		Cores:  lease.Cores,
		MemMB:  lease.MemMB,
		abort:  make(chan string, 1),
		done:   make(chan struct{}),
	}
	a.mu.Lock()
	a.running[payload.SlotID] = slot
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		if a.running[payload.SlotID] == slot {
			delete(a.running, payload.SlotID)
		}
		a.mu.Unlock()
		close(slot.done)
	}()

	started := time.Now()
	if err := cmd.Start(); err != nil {
		a.failSlot(payload.SlotID, "cannot start process: "+err.Error())
		return
	}
	a.mu.Lock()
	slot.PID = cmd.Process.Pid
	a.mu.Unlock()

	nice := plan.NiceLevel
	if a.cfg.NiceLevel > nice {
		nice = a.cfg.NiceLevel
	}
	if nice > 0 {
		if err := unix.Setpriority(unix.PRIO_PROCESS, slot.PID, nice); err != nil {
			log.Printf("slot %s: setpriority(%d) failed: %v", payload.SlotID, nice, err)
		}
	}

	a.sendEvent(SlotEvent{SlotID: payload.SlotID, State: "RUNNING"})

	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()

	var timeout <-chan time.Time
	if plan.TimeoutSec != nil && *plan.TimeoutSec > 0 {
		timer := time.NewTimer(time.Duration(*plan.TimeoutSec) * time.Second)
		defer timer.Stop()
		timeout = timer.C
	}

	aborted := false
	explicitAbort := false
	reason := ""
	select {
	case err = <-waitCh:
	case <-timeout:
		aborted, reason = true, "timeout"
		killProcessGroup(slot.PID)
		err = <-waitCh
	case abortReason := <-slot.abort:
		aborted, explicitAbort, reason = true, true, abortReason
		killProcessGroup(slot.PID)
		err = <-waitCh
	case <-ctx.Done():
		aborted, explicitAbort, reason = true, true, "agent shutting down"
		killProcessGroup(slot.PID)
		err = <-waitCh
	}

	_ = cmd.Process.Release()
	exitCode := 0
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			exitCode = exitErr.ExitCode()
		} else {
			exitCode = -1
			if reason == "" {
				reason = err.Error()
			}
		}
	}
	log.Printf("slot %s finished exit=%d aborted=%v duration=%s", payload.SlotID, exitCode, aborted, time.Since(started).Round(time.Millisecond))

	// Collect and ship results; upload logs before the event so the control
	// plane can parse metrics as soon as the event lands.
	globs := append([]string{}, plan.CollectGlobs...)
	globs = append(globs, "stdout.log", "stderr.log")
	files, err := collectFiles(slotDir, globs)
	if err != nil {
		log.Printf("slot %s: collect failed: %v", payload.SlotID, err)
	}
	archive := filepath.Join(a.cfg.WorkDir, "out", payload.SlotID+".tar.zst")
	if _, err := writeTarZst(archive, slotDir, files); err != nil {
		log.Printf("slot %s: archive failed: %v", payload.SlotID, err)
	}

	logPath := fmt.Sprintf("logs/%s/stdout.log", payload.SlotID)
	resultPath := fmt.Sprintf("results/%s/result_%s.tar.zst", payload.SlotID, payload.SlotID)
	upCtx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	if err := a.client.UploadObject(upCtx, logPath, stdoutPath); err != nil {
		log.Printf("slot %s: upload stdout failed: %v", payload.SlotID, err)
	}
	if err := a.client.UploadObject(upCtx, fmt.Sprintf("logs/%s/stderr.log", payload.SlotID), stderrPath); err != nil {
		log.Printf("slot %s: upload stderr failed: %v", payload.SlotID, err)
	}
	if err := a.client.UploadObject(upCtx, resultPath, archive); err != nil {
		log.Printf("slot %s: upload result failed: %v", payload.SlotID, err)
		resultPath = ""
	}

	state := "SUCCEEDED"
	switch {
	case explicitAbort:
		state = "ABORTED"
	case exitCode != 0:
		state = "FAILED"
	}
	code := exitCode
	a.sendEvent(SlotEvent{
		SlotID:     payload.SlotID,
		State:      state,
		ExitCode:   &code,
		ResultPath: resultPath,
		LogPath:    logPath,
		Message:    reason,
	})
}

func (a *Agent) failSlot(slotID, message string) {
	log.Printf("slot %s failed to start: %s", slotID, message)
	code := -1
	a.sendEvent(SlotEvent{SlotID: slotID, State: "FAILED", ExitCode: &code, Message: message})
}

func (a *Agent) sendEvent(event SlotEvent) {
	// A RUNNING report carries live resources so the control plane can free the
	// lease reservation and refresh node capacity in the same transaction,
	// closing the old "<=5s double-count / oversell" window.
	if event.State == "RUNNING" {
		if m, err := a.metrics(); err == nil {
			event.CPUFree = &m.CPUFree
			event.MemFreeMB = &m.MemFreeMB
			event.DiskFreeGB = &m.DiskFreeGB
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := a.client.SendSlotEvent(ctx, a.cfg.NodeID, event); err != nil {
		log.Printf("slot %s: send event %s failed: %v", event.SlotID, event.State, err)
	}
}

// handleAbort kills the slot's whole process group.
func (a *Agent) handleAbort(payload AbortSlotPayload) {
	a.mu.Lock()
	slot := a.running[payload.SlotID]
	a.mu.Unlock()
	if slot == nil {
		log.Printf("abort for unknown slot %s", payload.SlotID)
		return
	}
	reason := payload.Reason
	if reason == "" {
		reason = "aborted by control plane"
	}
	select {
	case slot.abort <- reason:
	default:
	}
	log.Printf("slot %s: abort requested (%s)", payload.SlotID, reason)
}

func killProcessGroup(pid int) {
	if pid <= 0 {
		return
	}
	// Negative pid targets the process group created via Setpgid.
	_ = unix.Kill(-pid, unix.SIGKILL)
	_ = unix.Kill(pid, unix.SIGKILL)
}

func substitute(s, slotDir, workspace string) string {
	s = strings.ReplaceAll(s, "{SLOT_DIR}", slotDir)
	if workspace != "" {
		s = strings.ReplaceAll(s, "{WORKSPACE}", workspace)
	} else {
		s = strings.ReplaceAll(s, "{WORKSPACE}", slotDir)
	}
	return s
}

// bindPorts reserves n ephemeral TCP ports on the given fabric address.
func bindPorts(fabricIP string, n int) ([]int, []net.Listener, error) {
	host := fabricIP
	if host == "" {
		host = "127.0.0.1"
	}
	ports := make([]int, 0, n)
	listeners := make([]net.Listener, 0, n)
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
		if err != nil {
			for _, existing := range listeners {
				_ = existing.Close()
			}
			return nil, nil, err
		}
		addr, ok := ln.Addr().(*net.TCPAddr)
		if !ok {
			_ = ln.Close()
			continue
		}
		ports = append(ports, addr.Port)
		listeners = append(listeners, ln)
	}
	return ports, listeners, nil
}

func (a *Agent) closeListeners(listeners []net.Listener) {
	for _, ln := range listeners {
		_ = ln.Close()
	}
}

func portString(ports []int) string {
	parts := make([]string, len(ports))
	for i, p := range ports {
		parts[i] = strconv.Itoa(p)
	}
	return strings.Join(parts, ",")
}
