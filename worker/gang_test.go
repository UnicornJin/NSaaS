package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Concurrent leases on the same host must never be handed the same port.
func TestAllocatePortsNoCollision(t *testing.T) {
	agent, _ := testAgent(t)

	const leases = 8
	const perLease = 2
	var wg sync.WaitGroup
	results := make([][]int, leases)
	errs := make([]error, leases)

	for i := 0; i < leases; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			owner := "lease-" + twoDigits(idx)
			ports, err := agent.allocatePorts("127.0.0.1", perLease, owner)
			if err != nil {
				errs[idx] = err
				return
			}
			results[idx] = ports
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("lease %d allocation failed: %v", i, err)
		}
	}
	seen := map[int]int{}
	for idx, ports := range results {
		if len(ports) != perLease {
			t.Fatalf("lease %d got %d ports, want %d", idx, len(ports), perLease)
		}
		for _, port := range ports {
			if other, dup := seen[port]; dup {
				t.Fatalf("port %d handed to lease %d and lease %d", port, other, idx)
			}
			seen[port] = idx
		}
	}

	// Releasing an owner makes its ports reusable.
	agent.freePorts("lease-00")
	if _, err := agent.allocatePorts("127.0.0.1", 1, "lease-new"); err != nil {
		t.Fatalf("allocate after release: %v", err)
	}
}

func TestReservedPortsReleasedWhenLeaseDropped(t *testing.T) {
	agent, _ := testAgent(t)
	agent.handleReserve(context.Background(), ReserveLeasePayload{
		LeaseID: "lease-x", SlotID: "s", Cores: 1, MemMB: 1, PortsNeeded: 2, FabricIP: "127.0.0.1",
	})
	agent.mu.Lock()
	before := len(agent.reservedPorts)
	agent.mu.Unlock()
	if before != 2 {
		t.Fatalf("expected 2 reserved ports, got %d", before)
	}
	agent.releaseLease("lease-x")
	agent.mu.Lock()
	after := len(agent.reservedPorts)
	agent.mu.Unlock()
	if after != 0 {
		t.Fatalf("ports leaked after release: %d", after)
	}
}

func TestRunBuildPublishesArtifact(t *testing.T) {
	agent, plane := testAgent(t)
	buildHash := strings.Repeat("c", 64)
	objectPath := "snapshots/" + strings.Repeat("c", 64) + ".tar.zst"
	plane.downloads[objectPath] = makeSnapshot(t, map[string]string{
		"Cargo.toml":  "[package]\nname = \"gang_sim\"\n",
		"src/main.rs": "fn main() {}\n",
	})

	payload := RunBuildPayload{
		BuildHash:    buildHash,
		SnapshotPath: objectPath,
		Cores:        2,
		MemMB:        512,
		BuildPlan: BuildPlan{
			Strategy:      "builder_distribute",
			RepoID:        "gang_proj",
			TreeHash:      strings.Repeat("c", 64),
			StreamKey:     "stream-a",
			BuildProfile:  "release",
			CompileCmd:    []string{"/bin/sh", "-c", "mkdir -p target/release && printf bin > target/release/gang_sim"},
			PreservePaths: []string{"target"},
			ArtifactGlobs: []string{"target/release/*"},
		},
	}
	agent.handleRunBuild(context.Background(), payload)

	states := plane.buildStates()
	if len(states) != 1 || states[0] != "BUILD_SUCCEEDED" {
		t.Fatalf("unexpected build events: %v", states)
	}
	artifactObject := "artifacts/" + buildHash + ".tar.zst"
	if _, ok := plane.uploads[artifactObject]; !ok {
		t.Fatalf("artifact not uploaded: %v", keys(plane.uploads))
	}
	if plane.builds[0].ObjectPath != artifactObject {
		t.Fatalf("event object path = %q", plane.builds[0].ObjectPath)
	}
	if !strings.Contains(plane.builds[0].LogPath, "/"+agent.cfg.NodeID+"/") {
		t.Fatalf("build log path is not per-node: %q", plane.builds[0].LogPath)
	}

	// A second RUN_BUILD for the same tree must reuse the workspace marker.
	agent.handleRunBuild(context.Background(), payload)
	states = plane.buildStates()
	if len(states) != 2 || states[1] != "BUILD_SUCCEEDED" {
		t.Fatalf("rebuild failed: %v", states)
	}
}

func TestRunBuildFailureIsReported(t *testing.T) {
	agent, plane := testAgent(t)
	buildHash := strings.Repeat("d", 64)
	objectPath := "snapshots/" + strings.Repeat("d", 64) + ".tar.zst"
	plane.downloads[objectPath] = makeSnapshot(t, map[string]string{"src/main.rs": "fn main(){}\n"})

	agent.handleRunBuild(context.Background(), RunBuildPayload{
		BuildHash:    buildHash,
		SnapshotPath: objectPath,
		BuildPlan: BuildPlan{
			RepoID:        "gang_proj",
			TreeHash:      strings.Repeat("d", 64),
			StreamKey:     "stream-a",
			BuildProfile:  "release",
			CompileCmd:    []string{"/bin/sh", "-c", "echo boom >&2; exit 7"},
			ArtifactGlobs: []string{"target/release/*"},
		},
	})

	states := plane.buildStates()
	if len(states) != 1 || states[0] != "BUILD_FAILED" {
		t.Fatalf("expected BUILD_FAILED, got %v", states)
	}
	if plane.builds[0].Message == "" {
		t.Fatal("failure event carries no message")
	}
}

func TestEnsureArtifactCachesAndReuses(t *testing.T) {
	agent, plane := testAgent(t)
	buildHash := strings.Repeat("e", 64)
	objectPath := "artifacts/" + buildHash + ".tar.zst"
	plane.downloads[objectPath] = makeSnapshot(t, map[string]string{
		"target/release/gang_sim": "binary",
	})

	var wg sync.WaitGroup
	dirs := make([]string, 4)
	errs := make([]error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			dir, err := agent.ensureArtifact(context.Background(), buildHash, objectPath)
			dirs[idx], errs[idx] = dir, err
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("ensureArtifact %d: %v", i, err)
		}
		if dirs[i] != dirs[0] {
			t.Fatalf("artifact dirs differ: %v", dirs)
		}
	}
	binary := filepath.Join(dirs[0], "target", "release", "gang_sim")
	raw, err := os.ReadFile(binary)
	if err != nil || string(raw) != "binary" {
		t.Fatalf("artifact not extracted: %q %v", raw, err)
	}
}

// Regression: the probe listener must be closed immediately. If it survived,
// a peer could complete the handshake against it and receive a RST when the
// listener finally closed (observed as "Connection reset by peer" mid-gang).
func TestAllocatePortsClosesProbeListeners(t *testing.T) {
	agent, _ := testAgent(t)
	ports, err := agent.allocatePorts("127.0.0.1", 1, "lease-probe")
	if err != nil {
		t.Fatalf("allocate: %v", err)
	}
	listener, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", ports[0]))
	if err != nil {
		t.Fatalf("probe listener still bound on port %d: %v", ports[0], err)
	}
	_ = listener.Close()

	second, err := agent.allocatePorts("127.0.0.1", 1, "lease-other")
	if err != nil {
		t.Fatalf("second allocate: %v", err)
	}
	if second[0] == ports[0] {
		t.Fatalf("reserved port %d was handed out twice", ports[0])
	}
}

// builder_distribute: a slot that carries an artifact must NOT compile again.
func TestStartWithArtifactSkipsCompile(t *testing.T) {
	agent, plane := testAgent(t)
	buildHash := strings.Repeat("f", 64)
	objectPath := "artifacts/" + buildHash + ".tar.zst"
	plane.downloads[objectPath] = makeSnapshot(t, map[string]string{
		"target/release/tool": "binary",
	})

	payload := StartSlotPayload{
		SlotID:             "slot_art",
		BuildHash:          buildHash,
		ArtifactObjectPath: objectPath,
		RunPlan: RunPlan{
			Argv: []string{"/bin/sh", "-c", "pwd; ls target/release"},
			Cwd:  "{ARTIFACT_DIR}",
		},
		BuildPlan: BuildPlan{
			RepoID:       "demo",
			TreeHash:     "tree",
			StreamKey:    "stream",
			BuildProfile: "release",
			CompileCmd:   []string{"/bin/sh", "-c", "echo compiled > should_not_run"},
		},
	}
	agent.handleStart(context.Background(), payload)

	marker := filepath.Join(agent.cfg.WorkDir, "workspaces", "demo", "stream", "release", "should_not_run")
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("artifact slot ran the compile command")
	}
	stdout := plane.uploads["logs/slot_art/stdout.log"]
	if !strings.Contains(stdout, "artifacts/"+buildHash) || !strings.Contains(stdout, "tool") {
		t.Fatalf("slot did not run inside the artifact dir: %q", stdout)
	}
	if got := plane.states(); len(got) != 2 || got[0] != "RUNNING" || got[1] != "SUCCEEDED" {
		t.Fatalf("unexpected states: %v", got)
	}
}

// Live logs: chunks must reach the control plane while the slot is still
// running, not only at completion.
func TestLogStreamPushesIncrementalChunks(t *testing.T) {
	agent, plane := testAgent(t)
	payload := StartSlotPayload{
		SlotID: "slot_logs",
		RunPlan: RunPlan{
			Argv: []string{"/bin/sh", "-c", "for i in 1 2 3; do echo line$i; sleep 1; done; echo oops >&2"},
			Cwd:  "{SLOT_DIR}",
		},
	}
	done := make(chan struct{})
	go func() {
		agent.handleStart(context.Background(), payload)
		close(done)
	}()

	if !waitFor(t, 5*time.Second, func() bool { return agent.runningCount() == 1 }) {
		t.Fatal("slot did not start")
	}
	if !waitFor(t, 4*time.Second, func() bool { return plane.chunkCount() > 0 }) {
		t.Fatal("no log chunk arrived while the slot was still running")
	}
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("slot did not finish")
	}

	stdout := plane.chunkText("stdout")
	for _, want := range []string{"line1", "line2", "line3"} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("streamed stdout missing %q: %q", want, stdout)
		}
	}
	if !strings.Contains(plane.chunkText("stderr"), "oops") {
		t.Fatalf("streamed stderr missing content: %q", plane.chunkText("stderr"))
	}
}
