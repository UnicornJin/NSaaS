package main

import (
	"log"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// gcSlots keeps the most recent failed slot directories (for debugging) and
// removes everything else that is no longer running. Successful slots are
// deleted immediately after their results are uploaded.
func (a *Agent) gcSlots() {
	root := filepath.Join(a.cfg.WorkDir, "slots")
	entries, err := os.ReadDir(root)
	if err != nil {
		return
	}

	a.mu.Lock()
	active := make(map[string]struct{}, len(a.running))
	for id := range a.running {
		active[id] = struct{}{}
	}
	a.mu.Unlock()

	type slotDir struct {
		path     string
		failed   bool
		modified time.Time
	}
	var failedDirs []slotDir
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		id := entry.Name()
		path := filepath.Join(root, id)
		if _, running := active[id]; running {
			continue
		}
		marker := filepath.Join(path, ".nsaas", "failed")
		info, statErr := os.Stat(marker)
		if statErr == nil {
			failedDirs = append(failedDirs, slotDir{path: path, failed: true, modified: info.ModTime()})
			continue
		}
		if err := os.RemoveAll(path); err != nil {
			log.Printf("gc: cannot remove slot dir %s: %v", path, err)
		}
	}

	keep := a.cfg.KeepFailedSlots
	sort.Slice(failedDirs, func(i, j int) bool { return failedDirs[i].modified.After(failedDirs[j].modified) })
	for idx, dir := range failedDirs {
		if idx < keep {
			continue
		}
		if err := os.RemoveAll(dir.path); err != nil {
			log.Printf("gc: cannot remove failed slot dir %s: %v", dir.path, err)
		}
	}
}

// markSlotFailed tags a slot directory so gcSlots retains it for debugging.
func (a *Agent) markSlotFailed(slotID string) {
	dir := filepath.Join(a.cfg.WorkDir, "slots", slotID, ".nsaas")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return
	}
	_ = os.WriteFile(filepath.Join(dir, "failed"), []byte(time.Now().UTC().Format(time.RFC3339)), 0o644)
}

// gcArtifacts enforces max_cached_artifacts (LRU by last use).
func (a *Agent) gcArtifacts(keep string) {
	maxCached := a.cfg.MaxCachedArtifacts
	if maxCached <= 0 {
		return
	}
	root := filepath.Join(a.cfg.WorkDir, "artifacts")
	entries, err := os.ReadDir(root)
	if err != nil {
		return
	}
	type artifactDir struct {
		path string
		used time.Time
	}
	var dirs []artifactDir
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		path := filepath.Join(root, entry.Name())
		used := time.Time{}
		if info, statErr := os.Stat(filepath.Join(path, ".nsaas", "last_used")); statErr == nil {
			used = info.ModTime()
		} else if info, statErr := os.Stat(path); statErr == nil {
			used = info.ModTime()
		}
		dirs = append(dirs, artifactDir{path: path, used: used})
	}
	if len(dirs) <= maxCached {
		return
	}
	sort.Slice(dirs, func(i, j int) bool { return dirs[i].used.After(dirs[j].used) })
	for idx, dir := range dirs {
		if idx < maxCached || dir.path == keep {
			continue
		}
		log.Printf("gc: evicting artifact cache %s (last used %s)", dir.path, dir.used.Format(time.RFC3339))
		if err := os.RemoveAll(dir.path); err != nil {
			log.Printf("gc: cannot evict artifact %s: %v", dir.path, err)
		}
	}
}

func touchArtifactLastUsed(dir string) {
	path := filepath.Join(dir, ".nsaas", "last_used")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return
	}
	now := time.Now()
	_ = os.WriteFile(path, []byte(now.UTC().Format(time.RFC3339)), 0o644)
	_ = os.Chtimes(path, now, now)
}
