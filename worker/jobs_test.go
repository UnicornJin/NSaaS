package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSubstituteJobs(t *testing.T) {
	cmd := []string{"/bin/sh", "-c", "cmake --build build -j 99 && ./ns3 build -j{JOBS}"}
	out := substituteJobs(cmd, 6)
	if out[2] != "cmake --build build -j6 && ./ns3 build -j6" {
		t.Fatalf("unexpected substitution: %q", out[2])
	}
}

func TestEffectiveJobsRespectsAdapterAndCores(t *testing.T) {
	agent, _ := testAgent(t)
	agent.cfg.ReserveCPU = 0

	if got := agent.effectiveJobs(BuildPlan{BuildCores: 2}); got != 2 {
		t.Fatalf("expected adapter-declared 2 jobs, got %d", got)
	}
	// Asking for more than the machine has must clamp to the usable CPUs.
	many := agent.effectiveJobs(BuildPlan{BuildCores: 4096})
	if many < 1 || many > 64 {
		t.Fatalf("jobs out of range: %d", many)
	}
	if got := agent.effectiveJobs(BuildPlan{BuildCores: 0}); got != 1 {
		t.Fatalf("zero declaration should fall back to 1, got %d", got)
	}
}

func TestGlobalWorkspaceLRU(t *testing.T) {
	agent, _ := testAgent(t)
	agent.cfg.MaxTotalWorkspaces = 3
	base := filepath.Join(agent.cfg.WorkDir, "workspaces")
	now := time.Now()

	var paths []string
	specs := [][2]string{
		{"proj-a-11111111", "stream-1"},
		{"proj-a-11111111", "stream-2"},
		{"proj-b-22222222", "stream-1"},
		{"proj-c-33333333", "stream-1"},
		{"proj-d-44444444", "stream-1"},
	}
	for idx, spec := range specs {
		ws := filepath.Join(base, spec[0], spec[1], "default")
		if err := os.MkdirAll(filepath.Join(ws, ".nsaas"), 0o755); err != nil {
			t.Fatal(err)
		}
		used := now.Add(time.Duration(idx) * time.Hour) // last spec is newest
		marker := filepath.Join(ws, ".nsaas", "last_used")
		if err := os.WriteFile(marker, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(marker, used, used); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, ws)
	}

	agent.pruneAllWorkspaces(paths[len(paths)-1])

	remaining := 0
	for _, spec := range specs {
		matches, _ := filepath.Glob(filepath.Join(base, spec[0], spec[1], "*"))
		remaining += len(matches)
	}
	if remaining != 3 {
		t.Fatalf("expected 3 workspaces across all projects, got %d", remaining)
	}
	for _, idx := range []int{0, 1} {
		if _, err := os.Stat(paths[idx]); !os.IsNotExist(err) {
			t.Fatalf("oldest workspace %s survived global LRU", paths[idx])
		}
	}
	if _, err := os.Stat(paths[len(paths)-1]); err != nil {
		t.Fatalf("newest workspace was evicted: %v", err)
	}
}
