package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// fakePlane records everything the agent reports.
type fakePlane struct {
	mu        sync.Mutex
	events    []SlotEvent
	builds    []BuildEvent
	chunks    []LogChunk
	acks      []LeaseAck
	uploads   map[string]string
	downloads map[string][]byte
}

func newFakePlane() *fakePlane {
	return &fakePlane{uploads: map[string]string{}, downloads: map[string][]byte{}}
}

func (f *fakePlane) Register(context.Context, NodeRegister) error { return nil }

func (f *fakePlane) Heartbeat(context.Context, HeartbeatRequest) (HeartbeatResponse, error) {
	return HeartbeatResponse{}, nil
}

func (f *fakePlane) PollCommands(context.Context, string, int) ([]Command, error) { return nil, nil }

func (f *fakePlane) AckLease(_ context.Context, _ string, ack LeaseAck) (LeaseAck, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acks = append(f.acks, ack)
	return ack, nil
}

func (f *fakePlane) SendSlotEvent(_ context.Context, _ string, ev SlotEvent) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, ev)
	return nil
}

func (f *fakePlane) UploadObject(_ context.Context, objectPath, filePath string) error {
	raw, err := os.ReadFile(filePath)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.uploads[objectPath] = string(raw)
	return nil
}

func (f *fakePlane) SendLogChunk(_ context.Context, _, _ string, chunk LogChunk) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.chunks = append(f.chunks, chunk)
	return nil
}

func (f *fakePlane) chunkCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.chunks)
}

func (f *fakePlane) chunkText(stream string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out string
	for _, chunk := range f.chunks {
		if chunk.Stream == stream {
			out += chunk.Data
		}
	}
	return out
}

func (f *fakePlane) SendBuildEvent(_ context.Context, _ string, ev BuildEvent) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.builds = append(f.builds, ev)
	return nil
}

func (f *fakePlane) buildStates() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.builds))
	for i, ev := range f.builds {
		out[i] = ev.State
	}
	return out
}

func (f *fakePlane) DownloadObject(_ context.Context, objectPath, destPath string) error {
	f.mu.Lock()
	payload, ok := f.downloads[objectPath]
	f.mu.Unlock()
	if !ok {
		return os.ErrNotExist
	}
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return err
	}
	return os.WriteFile(destPath, payload, 0o644)
}

func (f *fakePlane) states() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.events))
	for i, ev := range f.events {
		out[i] = ev.State
	}
	return out
}

func testAgent(t *testing.T) (*Agent, *fakePlane) {
	t.Helper()
	workDir := t.TempDir()
	cfg := Config{
		NodeID:       "test-node",
		ControlURL:   "http://127.0.0.1:1",
		Token:        "test",
		Tier:         "stable",
		Roles:        []string{"worker"},
		Fabrics:      map[string]string{"tailscale": "127.0.0.1"},
		Simulators:   []string{"mock"},
		WorkDir:      workDir,
		DiskFloorGB:  1,
		HeartbeatSec: 5,
		PollWaitSec:  1,
		ControlPort:  0,

		MaxBuildStreams:    3,
		BuildLockWaitSec:   60,
		BuildTimeoutSec:    120,
		MaxCachedArtifacts: 3,
		KeepFailedSlots:    5,
	}
	plane := newFakePlane()
	agent := NewAgent(cfg)
	agent.client = plane
	for _, dir := range []string{workDir, filepath.Join(workDir, "slots"), filepath.Join(workDir, "out")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
	}
	return agent, plane
}

func pidAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

// A slot that spawns a grandchild must have its whole process group killed.
func TestAbortKillsProcessGroup(t *testing.T) {
	agent, plane := testAgent(t)
	slotID := "slot_abort"
	script := "sleep 120 & echo $! > child.pid; sleep 120"

	payload := StartSlotPayload{
		SlotID: slotID,
		RunPlan: RunPlan{
			Argv:         []string{"/bin/sh", "-c", script},
			Cwd:          "{SLOT_DIR}",
			CollectGlobs: []string{"*.pid", "metrics.json"},
		},
	}
	done := make(chan struct{})
	go func() {
		agent.handleStart(context.Background(), payload)
		close(done)
	}()

	if !waitFor(t, 10*time.Second, func() bool { return agent.runningCount() == 1 }) {
		t.Fatal("slot did not start")
	}
	agent.mu.Lock()
	pid := agent.running[slotID].PID
	agent.mu.Unlock()

	agent.handleAbort(AbortSlotPayload{SlotID: slotID, Reason: "cancelled by test"})

	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("slot did not finish after abort")
	}

	if pidAlive(pid) {
		t.Fatalf("leader pid %d still alive", pid)
	}
	childRaw, err := os.ReadFile(filepath.Join(agent.cfg.WorkDir, "slots", slotID, "child.pid"))
	if err != nil {
		t.Fatalf("child pid file: %v", err)
	}
	childPid, err := parseInt(strings.TrimSpace(string(childRaw)))
	if err != nil {
		t.Fatalf("parse child pid %q: %v", childRaw, err)
	}
	if pidAlive(int(childPid)) {
		t.Fatalf("grandchild pid %d survived the process-group kill", childPid)
	}

	states := plane.states()
	if len(states) < 2 || states[0] != "RUNNING" || states[len(states)-1] != "ABORTED" {
		t.Fatalf("unexpected event sequence: %v", states)
	}
	if _, ok := plane.uploads["results/"+slotID+"/result_"+slotID+".tar.zst"]; !ok {
		t.Fatalf("result archive was not uploaded: %v", keys(plane.uploads))
	}
}

func TestTimeoutKillsAndFails(t *testing.T) {
	agent, plane := testAgent(t)
	timeout := 1
	slotID := "slot_timeout"
	payload := StartSlotPayload{
		SlotID: slotID,
		RunPlan: RunPlan{
			Argv:       []string{"/bin/sh", "-c", "sleep 60"},
			Cwd:        "{SLOT_DIR}",
			TimeoutSec: &timeout,
		},
	}
	started := time.Now()
	agent.handleStart(context.Background(), payload)
	if elapsed := time.Since(started); elapsed > 20*time.Second {
		t.Fatalf("timeout not enforced, took %s", elapsed)
	}
	states := plane.states()
	if states[len(states)-1] != "FAILED" {
		t.Fatalf("expected FAILED after timeout, got %v", states)
	}
	if agent.runningCount() != 0 {
		t.Fatal("slot still tracked after timeout")
	}
}

func TestSuccessfulSlotUploadsLogsAndResult(t *testing.T) {
	agent, plane := testAgent(t)
	slotID := "slot_ok"
	payload := StartSlotPayload{
		SlotID: slotID,
		RunPlan: RunPlan{
			Argv:         []string{"/bin/sh", "-c", "cat input.txt; echo hello > metrics.json; echo out; echo err >&2"},
			Cwd:          "{SLOT_DIR}",
			FilesToWrite: map[string]string{"input.txt": "payload"},
			CollectGlobs: []string{"metrics.json"},
		},
	}
	agent.handleStart(context.Background(), payload)

	if got := plane.states(); len(got) != 2 || got[0] != "RUNNING" || got[1] != "SUCCEEDED" {
		t.Fatalf("unexpected states: %v", got)
	}
	// files_to_write is proven through stdout (the slot dir is GC'd on success).
	stdout := plane.uploads["logs/"+slotID+"/stdout.log"]
	if !strings.Contains(stdout, "payload") || !strings.Contains(stdout, "out") {
		t.Fatalf("files_to_write / stdout not captured: %q", stdout)
	}
	if _, err := os.Stat(filepath.Join(agent.cfg.WorkDir, "slots", slotID)); !os.IsNotExist(err) {
		t.Fatal("successful slot directory should have been garbage collected")
	}
	for _, path := range []string{
		"logs/" + slotID + "/stdout.log",
		"logs/" + slotID + "/stderr.log",
		"results/" + slotID + "/result_" + slotID + ".tar.zst",
	} {
		if _, ok := plane.uploads[path]; !ok {
			t.Fatalf("missing upload %s (have %v)", path, keys(plane.uploads))
		}
	}
}

func TestReserveRespectsDiskFloor(t *testing.T) {
	agent, plane := testAgent(t)
	agent.cfg.DiskFloorGB = 1 << 40 // impossible floor
	agent.handleReserve(context.Background(), ReserveLeasePayload{
		LeaseID: "lease_1", SlotID: "s1", Cores: 1, MemMB: 1, PortsNeeded: 0,
	})
	if len(plane.acks) != 1 || plane.acks[0].Accepted {
		t.Fatalf("expected refusal, got %+v", plane.acks)
	}
	if !strings.Contains(plane.acks[0].Reason, "disk_free_gb") {
		t.Fatalf("unexpected refusal reason: %s", plane.acks[0].Reason)
	}
}

func TestReserveAndReleaseLease(t *testing.T) {
	agent, plane := testAgent(t)
	agent.handleReserve(context.Background(), ReserveLeasePayload{
		LeaseID: "lease_2", SlotID: "s2", Cores: 1, MemMB: 8, PortsNeeded: 2, FabricIP: "127.0.0.1",
	})
	if len(plane.acks) != 1 || !plane.acks[0].Accepted {
		t.Fatalf("lease not accepted: %+v", plane.acks)
	}
	if len(plane.acks[0].Ports) != 2 {
		t.Fatalf("expected 2 probed ports, got %v", plane.acks[0].Ports)
	}
	agent.mu.Lock()
	leases := len(agent.leases)
	agent.mu.Unlock()
	if leases != 1 {
		t.Fatalf("expected 1 local lease, got %d", leases)
	}
	agent.handleRelease(ReleaseLeasePayload{LeaseID: "lease_2"})
	agent.mu.Lock()
	leases = len(agent.leases)
	agent.mu.Unlock()
	if leases != 0 {
		t.Fatalf("lease not released: %d", leases)
	}
}

func TestPausedAgentRefusesLeases(t *testing.T) {
	agent, plane := testAgent(t)
	agent.setPaused(true)
	agent.handleReserve(context.Background(), ReserveLeasePayload{
		LeaseID: "lease_3", SlotID: "s3", Cores: 1, MemMB: 1,
	})
	if len(plane.acks) != 1 || plane.acks[0].Accepted {
		t.Fatalf("paused agent accepted a lease: %+v", plane.acks)
	}
	if agent.status() != "PAUSED" {
		t.Fatalf("status = %s", agent.status())
	}
}

func keys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
