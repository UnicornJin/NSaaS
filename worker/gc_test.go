package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestGcSlotsKeepsRecentFailuresOnly(t *testing.T) {
	agent, _ := testAgent(t)
	agent.cfg.KeepFailedSlots = 1
	root := filepath.Join(agent.cfg.WorkDir, "slots")

	now := time.Now()
	var failed []string
	for i := 0; i < 3; i++ {
		id := "slot_fail_" + twoDigits(i)
		dir := filepath.Join(root, id, ".nsaas")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		marker := filepath.Join(dir, "failed")
		if err := os.WriteFile(marker, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		ts := now.Add(time.Duration(i) * time.Minute)
		if err := os.Chtimes(marker, ts, ts); err != nil {
			t.Fatal(err)
		}
		failed = append(failed, id)
	}
	for i := 0; i < 2; i++ {
		if err := os.MkdirAll(filepath.Join(root, "slot_ok_"+twoDigits(i)), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	agent.gcSlots()

	if _, err := os.Stat(filepath.Join(root, failed[1])); !os.IsNotExist(err) {
		t.Fatalf("older failed slot %s should have been pruned", failed[1])
	}
	if _, err := os.Stat(filepath.Join(root, failed[2])); err != nil {
		t.Fatalf("newest failed slot must be kept: %v", err)
	}
	for i := 0; i < 2; i++ {
		if _, err := os.Stat(filepath.Join(root, "slot_ok_"+twoDigits(i))); !os.IsNotExist(err) {
			t.Fatalf("successful slot dir %d should be deleted", i)
		}
	}
}

func TestGcArtifactsLRUEviction(t *testing.T) {
	agent, _ := testAgent(t)
	agent.cfg.MaxCachedArtifacts = 2
	root := filepath.Join(agent.cfg.WorkDir, "artifacts")
	now := time.Now()

	var dirs []string
	for i := 0; i < 4; i++ {
		dir := filepath.Join(root, "hash"+twoDigits(i))
		if err := os.MkdirAll(filepath.Join(dir, ".nsaas"), 0o755); err != nil {
			t.Fatal(err)
		}
		marker := filepath.Join(dir, ".nsaas", "last_used")
		if err := os.WriteFile(marker, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		ts := now.Add(time.Duration(i) * time.Hour)
		if err := os.Chtimes(marker, ts, ts); err != nil {
			t.Fatal(err)
		}
		dirs = append(dirs, dir)
	}

	agent.gcArtifacts(dirs[3])

	if _, err := os.Stat(dirs[0]); !os.IsNotExist(err) {
		t.Fatal("oldest artifact should be evicted")
	}
	if _, err := os.Stat(dirs[1]); !os.IsNotExist(err) {
		t.Fatal("second oldest artifact should be evicted")
	}
	for _, dir := range dirs[2:] {
		if _, err := os.Stat(dir); err != nil {
			t.Fatalf("recent artifact %s must survive: %v", dir, err)
		}
	}
}
