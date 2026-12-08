package main

import (
	"archive/tar"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestCollectAndArchive(t *testing.T) {
	dir := t.TempDir()
	for name, content := range map[string]string{
		"metrics.json":     `{"ok": true}`,
		"stdout.log":       "out\n",
		"nested/data.json": "{}",
		"ignored.bin":      "nope",
	} {
		full := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	files, err := collectFiles(dir, []string{"*.json", "*.log", "nested/*.json"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"metrics.json", "nested/data.json", "stdout.log"}
	if len(files) != len(want) {
		t.Fatalf("collectFiles = %v, want %v", files, want)
	}
	for i, name := range want {
		if files[i] != name {
			t.Fatalf("collectFiles[%d] = %s, want %s", i, files[i], name)
		}
	}

	archive := filepath.Join(t.TempDir(), "out.tar.zst")
	size, err := writeTarZst(archive, dir, files)
	if err != nil {
		t.Fatalf("writeTarZst: %v", err)
	}
	if size <= 0 {
		t.Fatal("empty archive")
	}

	// Round-trip: decompress and check the members.
	raw, err := os.Open(archive)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	dec, err := zstd.NewReader(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer dec.Close()
	tr := tar.NewReader(dec)
	found := map[string]string{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		found[hdr.Name] = string(body)
	}
	if found["metrics.json"] != `{"ok": true}` || found["stdout.log"] != "out\n" {
		t.Fatalf("archive contents wrong: %v", found)
	}
}

func TestSafeJoinRejectsTraversal(t *testing.T) {
	base := t.TempDir()
	for _, bad := range []string{"../escape", "/etc/passwd", "a/../../b"} {
		if _, err := safeJoin(base, bad); err == nil {
			t.Fatalf("safeJoin accepted %q", bad)
		}
	}
	good, err := safeJoin(base, "sub/dir/file.txt")
	if err != nil {
		t.Fatalf("safeJoin rejected a normal path: %v", err)
	}
	if good != filepath.Join(base, "sub/dir/file.txt") {
		t.Fatalf("safeJoin = %s", good)
	}
}
