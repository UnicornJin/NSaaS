package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Same source tree, different build recipe -> must NOT take the fast path.
func TestBuildFingerprintInvalidatesFastPath(t *testing.T) {
	agent, plane := testAgent(t)
	tree := strings.Repeat("a", 64)
	objectPath := "snapshots/" + tree + ".tar.zst"
	plane.downloads[objectPath] = makeSnapshot(t, map[string]string{
		"src/main.cpp": "int main(){return 0;}\n",
	})

	plan := BuildPlan{
		RepoID:           "demo",
		TreeHash:         tree,
		StreamKey:        "s",
		BuildProfile:     "default",
		CompileCmd:       []string{"/bin/sh", "-c", "mkdir -p build && echo x >> build/count"},
		PreservePaths:    []string{"build"},
		BuildCores:       4,
		BuildFingerprint: "fp-aaaa",
	}
	ws, err := agent.prepareWorkspace(context.Background(), "s1", plan, objectPath)
	if err != nil {
		t.Fatalf("first build: %v", err)
	}
	if got := readCount(t, filepath.Join(ws, "build", "count")); got != 1 {
		t.Fatalf("first build count=%d", got)
	}

	// Identical recipe -> reuse, no second compile.
	if _, err := agent.prepareWorkspace(context.Background(), "s2", plan, objectPath); err != nil {
		t.Fatalf("reuse: %v", err)
	}
	if got := readCount(t, filepath.Join(ws, "build", "count")); got != 1 {
		t.Fatalf("identical fingerprint should reuse (count=%d)", got)
	}

	// Only the recipe changed (build_cmd / build_cores) -> must rebuild.
	plan.BuildFingerprint = "fp-bbbb"
	if _, err := agent.prepareWorkspace(context.Background(), "s3", plan, objectPath); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	if got := readCount(t, filepath.Join(ws, "build", "count")); got != 2 {
		t.Fatalf("changed build fingerprint must rebuild (count=%d)", got)
	}
}

func TestSetupTimeoutKillsProcessGroup(t *testing.T) {
	agent, plane := testAgent(t)
	slotID := "slot_setup_timeout"
	payload := StartSlotPayload{
		SlotID: slotID,
		RunPlan: RunPlan{
			Argv:            []string{"/bin/sh", "-c", "echo should-not-run"},
			Cwd:             "{SLOT_DIR}",
			SetupCmd:        "sleep 300 & echo $! > child.pid; sleep 300",
			SetupTimeoutSec: 1,
		},
	}
	started := time.Now()
	agent.handleStart(context.Background(), payload)
	elapsed := time.Since(started)
	if elapsed > 15*time.Second {
		t.Fatalf("setup timeout not enforced, took %s", elapsed)
	}

	states := plane.states()
	if len(states) == 0 || states[len(states)-1] != "FAILED" {
		t.Fatalf("expected FAILED after setup timeout, got %v", states)
	}
	if !strings.Contains(plane.events[len(plane.events)-1].Message, "timed out") {
		t.Fatalf("failure message should mention the timeout: %q", plane.events[len(plane.events)-1].Message)
	}
	raw, err := os.ReadFile(filepath.Join(agent.cfg.WorkDir, "slots", slotID, "child.pid"))
	if err != nil {
		t.Fatalf("child pid file: %v", err)
	}
	childPid, err := parseInt(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatalf("parse child pid: %v", err)
	}
	if pidAlive(int(childPid)) {
		t.Fatalf("setup child %d survived the timeout", childPid)
	}
}

func TestTeardownTimeoutIsBoundedAndNonFatal(t *testing.T) {
	agent, plane := testAgent(t)
	slotID := "slot_teardown_timeout"
	payload := StartSlotPayload{
		SlotID: slotID,
		RunPlan: RunPlan{
			Argv: []string{"/bin/sh", "-c", "echo main-ok"},
			Cwd:  "{SLOT_DIR}",
			// The successful slot dir is GC'd, so park the pid file one level up.
			TeardownCmd:        `sleep 300 & echo $! > "$NSAAS_SLOT_DIR/../teardown.pid"; sleep 300`,
			TeardownTimeoutSec: 1,
		},
	}
	started := time.Now()
	agent.handleStart(context.Background(), payload)
	elapsed := time.Since(started)
	if elapsed > 15*time.Second {
		t.Fatalf("teardown timeout not enforced, took %s", elapsed)
	}

	states := plane.states()
	if len(states) != 2 || states[0] != "RUNNING" || states[1] != "SUCCEEDED" {
		t.Fatalf("teardown timeout must not fail the slot: %v", states)
	}
	raw, err := os.ReadFile(filepath.Join(agent.cfg.WorkDir, "slots", "teardown.pid"))
	if err != nil {
		t.Fatalf("teardown pid file: %v", err)
	}
	childPid, _ := parseInt(strings.TrimSpace(string(raw)))
	if pidAlive(int(childPid)) {
		t.Fatalf("teardown child %d survived the timeout", childPid)
	}
}

func TestIsPreservedSupportsGlobPatterns(t *testing.T) {
	preserve := []string{"extern/et_def/et_def.pb.*", "build"}
	cases := map[string]bool{
		"extern/et_def/et_def.pb.cc":    true,
		"extern/et_def/et_def.pb.h":     true,
		"extern/et_def/et_def.proto":    false,
		"extern/et_def/nested/other.cc": false,
		"build/x.o":                     true,
	}
	for rel, want := range cases {
		if got := isPreserved(rel, preserve); got != want {
			t.Fatalf("isPreserved(%q) = %v, want %v", rel, got, want)
		}
	}
}
