package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestFlockIsExclusiveAndReusable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ws", ".nsaas.lock")

	first, err := AcquireLock(path, time.Second)
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}

	// A second process (emulated by a second file descriptor) must be refused.
	if _, err := AcquireLock(path, 150*time.Millisecond); err != ErrLockBusy {
		if err == nil {
			t.Fatal("second acquire unexpectedly succeeded")
		}
		t.Fatalf("expected ErrLockBusy, got %v", err)
	}

	if err := first.Release(); err != nil {
		t.Fatalf("release: %v", err)
	}

	second, err := AcquireLock(path, time.Second)
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	if err := second.Release(); err != nil {
		t.Fatalf("second release: %v", err)
	}
}

func TestFlockSurvivesLockFileEarlierCreation(t *testing.T) {
	// Same file, two sequential holders: the OS lock must be attached to the fd,
	// not to the path, so a stale file on disk is harmless.
	path := filepath.Join(t.TempDir(), "stale.lock")
	if err := os.WriteFile(path, []byte("stale"), 0o644); err != nil {
		t.Fatal(err)
	}
	lock, err := AcquireLock(path, time.Second)
	if err != nil {
		t.Fatalf("acquire over stale file: %v", err)
	}
	_ = lock.Release()
}
