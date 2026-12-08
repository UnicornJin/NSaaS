package main

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func makeSnapshot(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(zw)
	for name, content := range files {
		if err := tw.WriteHeader(&tar.Header{
			Name: name, Mode: 0o644, Size: int64(len(content)), Typeflag: tar.TypeReg,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestPrepareWorkspaceBuildsOnceThenReuses(t *testing.T) {
	agent, plane := testAgent(t)
	tree := strings.Repeat("a", 64)
	objectPath := "snapshots/" + tree + ".tar.zst"
	plane.downloads[objectPath] = makeSnapshot(t, map[string]string{
		"src/main.cpp":   "int main(){return 0;}\n",
		"src/util.cpp":   "int util(){return 1;}\n",
		"CMakeLists.txt": "project(demo)\n",
	})

	plan := BuildPlan{
		Strategy:      "on_worker_incremental",
		RepoID:        "demo",
		TreeHash:      tree,
		StreamKey:     "stream-a",
		BuildProfile:  "default",
		CompileCmd:    []string{"/bin/sh", "-c", "mkdir -p build && echo built >> build/count"},
		PreservePaths: []string{"build"},
	}

	ws, err := agent.prepareWorkspace(context.Background(), "slot-1", plan, objectPath)
	if err != nil {
		t.Fatalf("prepareWorkspace: %v", err)
	}
	if _, err := os.Stat(filepath.Join(ws, "src", "main.cpp")); err != nil {
		t.Fatalf("snapshot not materialised: %v", err)
	}
	count := readCount(t, filepath.Join(ws, "build", "count"))
	if count != 1 {
		t.Fatalf("expected 1 build, got %d", count)
	}

	// Simulate compiled output that must survive later syncs.
	buildArtifact := filepath.Join(ws, "build", "demo")
	if err := os.MkdirAll(filepath.Dir(buildArtifact), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(buildArtifact, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}

	// Same tree again (e.g. a second slot on this node) must not recompile.
	ws2, err := agent.prepareWorkspace(context.Background(), "slot-2", plan, objectPath)
	if err != nil {
		t.Fatalf("second prepareWorkspace: %v", err)
	}
	if ws2 != ws {
		t.Fatalf("workspace changed: %s != %s", ws2, ws)
	}
	if got := readCount(t, filepath.Join(ws, "build", "count")); got != 1 {
		t.Fatalf("workspace was rebuilt for an unchanged tree (count=%d)", got)
	}
	if _, err := os.Stat(buildArtifact); err != nil {
		t.Fatalf("preserved build output disappeared: %v", err)
	}

	// A new tree hash must rebuild in the same workspace.
	plan.TreeHash = strings.Repeat("b", 64)
	plane.downloads["snapshots/"+plan.TreeHash+".tar.zst"] = makeSnapshot(t, map[string]string{
		"src/main.cpp": "int main(){return 2;}\n",
	})
	if _, err := agent.prepareWorkspace(context.Background(), "slot-3", plan, "snapshots/"+plan.TreeHash+".tar.zst"); err != nil {
		t.Fatalf("third prepareWorkspace: %v", err)
	}
	if got := readCount(t, filepath.Join(ws, "build", "count")); got != 2 {
		t.Fatalf("changed tree did not rebuild (count=%d)", got)
	}
	if _, err := os.Stat(buildArtifact); err != nil {
		t.Fatalf("preserved build output disappeared after rebuild: %v", err)
	}
}

func TestExtractTarZst(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "snap.tar.zst")
	if err := os.WriteFile(archive, makeSnapshot(t, map[string]string{"a/b.txt": "hello"}), 0o644); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(dir, "out")
	if err := extractTarZst(archive, dest); err != nil {
		t.Fatalf("extract: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(dest, "a", "b.txt"))
	if err != nil || string(raw) != "hello" {
		t.Fatalf("unexpected extract result: %q %v", raw, err)
	}
}

func TestExtractRejectsTraversal(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(dir, "evil.tar.zst")
	if err := os.WriteFile(archive, makeSnapshot(t, map[string]string{"../escape.txt": "x"}), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := extractTarZst(archive, filepath.Join(dir, "out")); err == nil {
		t.Fatal("tar traversal was not rejected")
	}
}

func readCount(t *testing.T, path string) int {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		return 0
	}
	defer f.Close()
	raw, err := io.ReadAll(f)
	if err != nil {
		return 0
	}
	return len(strings.Split(strings.TrimSpace(string(raw)), "\n"))
}

func TestConcurrentStreamsDoNotShareExtraction(t *testing.T) {
	agent, plane := testAgent(t)
	tree := strings.Repeat("d", 64)
	objectPath := "snapshots/" + tree + ".tar.zst"
	files := map[string]string{}
	for i := 1; i <= 10; i++ {
		files["src/mod_"+twoDigits(i)+".cpp"] = "int f" + twoDigits(i) + "(){return " + twoDigits(i) + ";}\n"
	}
	files["CMakeLists.txt"] = "project(demo)\n"
	plane.downloads[objectPath] = makeSnapshot(t, files)

	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			plan := BuildPlan{
				RepoID:        "demo",
				TreeHash:      tree,
				StreamKey:     "stream-" + twoDigits(idx%2),
				BuildProfile:  "Release",
				CompileCmd:    []string{"/bin/sh", "-c", "test -f CMakeLists.txt"},
				PreservePaths: []string{"build"},
			}
			ws, err := agent.prepareWorkspace(context.Background(), "slot-"+twoDigits(idx), plan, objectPath)
			if err != nil {
				errs[idx] = err
				return
			}
			if _, statErr := os.Stat(filepath.Join(ws, "CMakeLists.txt")); statErr != nil {
				errs[idx] = statErr
			}
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent prepare %d failed: %v", i, err)
		}
	}
}
