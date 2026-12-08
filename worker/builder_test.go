package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func mtime(t *testing.T, path string) time.Time {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return info.ModTime()
}

// The core M2 requirement: touching one translation unit must not rewrite the
// other nine files' mtimes (otherwise Ninja/CMake rebuilds everything).
func TestSyncTreeOnlyTouchesChangedFiles(t *testing.T) {
	src := t.TempDir()
	dst := t.TempDir()
	for i := 1; i <= 10; i++ {
		writeFile(t, filepath.Join(src, "src", "mod_"+twoDigits(i)+".cpp"), "int f"+twoDigits(i)+"(){return "+twoDigits(i)+";}\n")
	}

	stats, err := syncTree(src, dst, []string{"build"})
	if err != nil {
		t.Fatalf("first sync: %v", err)
	}
	if stats.Copied != 10 || stats.Removed != 0 {
		t.Fatalf("first sync stats = %s, want copied=10", stats)
	}

	// Backdate every file so an unwanted rewrite is unmistakable.
	past := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	var before = map[string]time.Time{}
	for i := 1; i <= 10; i++ {
		path := filepath.Join(dst, "src", "mod_"+twoDigits(i)+".cpp")
		if err := os.Chtimes(path, past, past); err != nil {
			t.Fatalf("chtimes: %v", err)
		}
		before[path] = mtime(t, path)
	}

	// Change exactly one translation unit.
	writeFile(t, filepath.Join(src, "src", "mod_05.cpp"), "int f05(){return 500;}\n")

	stats, err = syncTree(src, dst, []string{"build"})
	if err != nil {
		t.Fatalf("second sync: %v", err)
	}
	if stats.Copied != 1 || stats.Unchanged != 9 || stats.Removed != 0 {
		t.Fatalf("second sync stats = %s, want copied=1 unchanged=9", stats)
	}

	for i := 1; i <= 10; i++ {
		name := "mod_" + twoDigits(i) + ".cpp"
		path := filepath.Join(dst, "src", name)
		after := mtime(t, path)
		if i == 5 {
			if after.Equal(before[path]) {
				t.Fatalf("%s should have been rewritten", name)
			}
			raw, _ := os.ReadFile(path)
			if string(raw) != "int f05(){return 500;}\n" {
				t.Fatalf("%s content not updated: %q", name, raw)
			}
			continue
		}
		if !after.Equal(before[path]) {
			t.Fatalf("%s mtime changed (%s -> %s) without a content change", name, before[path], after)
		}
	}
}

func TestSyncTreePreservesBuildOutputsAndDeletesRemovedSources(t *testing.T) {
	src := t.TempDir()
	dst := t.TempDir()

	writeFile(t, filepath.Join(src, "a.cpp"), "a\n")
	writeFile(t, filepath.Join(src, "obsolete.cpp"), "gone\n")
	writeFile(t, filepath.Join(src, "build", "should-not-be-copied.o"), "x\n")

	// Pre-existing build outputs from a previous compilation.
	writeFile(t, filepath.Join(dst, "build", "CMakeCache.txt"), "cache\n")
	writeFile(t, filepath.Join(dst, "build", "a.cpp.o"), "object\n")
	writeFile(t, filepath.Join(dst, ".nsaas", "build.json"), "{}\n")

	stats, err := syncTree(src, dst, []string{"build"})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if stats.Copied != 2 {
		t.Fatalf("expected 2 source files copied, got %s", stats)
	}

	if _, err := os.Stat(filepath.Join(dst, "build", "CMakeCache.txt")); err != nil {
		t.Fatalf("preserved build dir was touched: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dst, "build", "a.cpp.o")); err != nil {
		t.Fatalf("preserved object file was removed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dst, ".nsaas", "build.json")); err != nil {
		t.Fatalf("worker metadata was removed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dst, "build", "should-not-be-copied.o")); err == nil {
		t.Fatal("snapshot build artifacts must not be copied into the workspace")
	}

	// Drop a source from the snapshot: it must disappear from the workspace.
	if err := os.Remove(filepath.Join(src, "obsolete.cpp")); err != nil {
		t.Fatal(err)
	}
	stats, err = syncTree(src, dst, []string{"build"})
	if err != nil {
		t.Fatalf("second sync: %v", err)
	}
	if stats.Removed != 1 {
		t.Fatalf("expected 1 removal, got %s", stats)
	}
	if _, err := os.Stat(filepath.Join(dst, "obsolete.cpp")); !os.IsNotExist(err) {
		t.Fatal("removed source is still in the workspace")
	}
}

func TestPruneWorkspacesLRU(t *testing.T) {
	agent, _ := testAgent(t)
	agent.cfg.MaxBuildStreams = 3
	base := filepath.Join(agent.cfg.WorkDir, "workspaces", "demo")
	now := time.Now()
	paths := []string{}
	for i := 0; i < 5; i++ {
		ws := filepath.Join(base, "stream-"+twoDigits(i), "default")
		if err := os.MkdirAll(filepath.Join(ws, ".nsaas"), 0o755); err != nil {
			t.Fatal(err)
		}
		used := now.Add(time.Duration(i) * time.Hour) // stream-04 is newest
		if err := os.WriteFile(filepath.Join(ws, ".nsaas", "last_used"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(filepath.Join(ws, ".nsaas", "last_used"), used, used); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, ws)
	}

	agent.pruneWorkspaces("demo", paths[4])

	streams, err := os.ReadDir(base)
	if err != nil {
		t.Fatal(err)
	}
	remaining := 0
	for _, stream := range streams {
		profiles, err := os.ReadDir(filepath.Join(base, stream.Name()))
		if err != nil {
			continue
		}
		remaining += len(profiles)
	}
	if remaining != 3 {
		t.Fatalf("expected 3 workspaces after LRU prune, got %d", remaining)
	}
	for _, idx := range []int{0, 1} {
		if _, err := os.Stat(paths[idx]); !os.IsNotExist(err) {
			t.Fatalf("oldest workspace %s was not evicted", paths[idx])
		}
	}
	if _, err := os.Stat(paths[4]); err != nil {
		t.Fatalf("newest workspace was evicted: %v", err)
	}
}

func twoDigits(i int) string {
	if i < 10 {
		return "0" + string(rune('0'+i))
	}
	return string(rune('0'+i/10)) + string(rune('0'+i%10))
}
