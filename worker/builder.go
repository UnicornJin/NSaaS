package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

// BuildPlan mirrors control_plane.models.BuildPlan. An empty CompileCmd means
// "no build step" (e.g. the mock adapter) and the worker skips BUILDING.
type BuildPlan struct {
	Strategy         string            `json:"strategy"`
	RepoID           string            `json:"repo_id"`
	TreeHash         string            `json:"tree_hash"`
	StreamKey        string            `json:"stream_key"`
	BuildProfile     string            `json:"build_profile"`
	CompileCmd       []string          `json:"compile_cmd"`
	BuildCores       int               `json:"build_cores"`
	BuildFingerprint string            `json:"build_fingerprint"`
	Env              map[string]string `json:"env"`
	PreservePaths    []string          `json:"preserve_paths"`
	ArtifactGlobs    []string          `json:"artifact_globs"`
	BuildMemMB       int               `json:"build_mem_mb"`
}

type buildMarker struct {
	TreeHash         string `json:"tree_hash"`
	BuildFingerprint string `json:"build_fingerprint"`
	BuiltAt          string `json:"built_at"`
}

// SyncStats reports what an incremental workspace sync actually touched.
type SyncStats struct {
	Copied    int
	Removed   int
	Unchanged int
}

func (s SyncStats) String() string {
	return fmt.Sprintf("copied=%d removed=%d unchanged=%d", s.Copied, s.Removed, s.Unchanged)
}

func (a *Agent) workspacePath(plan BuildPlan) string {
	return filepath.Join(
		a.cfg.WorkDir, "workspaces",
		sanitizeSegment(plan.RepoID),
		sanitizeSegment(plan.StreamKey),
		sanitizeSegment(plan.BuildProfile),
	)
}

func (a *Agent) lockPath(plan BuildPlan) string {
	return filepath.Join(
		a.cfg.WorkDir, "locks",
		sanitizeSegment(plan.RepoID),
		sanitizeSegment(plan.StreamKey)+"."+sanitizeSegment(plan.BuildProfile)+".lock",
	)
}

// sanitizeSegment keeps workspace paths inside the work dir and stable across
// stream keys like "dev-seat:main".
func sanitizeSegment(in string) string {
	if in == "" {
		return "_"
	}
	var b strings.Builder
	for _, r := range in {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '-' || r == '_' || r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	out := b.String()
	if out == "" || out == "." || out == ".." {
		return "_"
	}
	return out
}

// prepareWorkspace materialises the snapshot into the persistent workspace,
// synchronising only files whose content actually changed, then runs the
// adapter's compile command under an exclusive flock.
func (a *Agent) prepareWorkspace(
	ctx context.Context, slotID string, plan BuildPlan, snapshotPath string,
) (string, error) {
	ws := a.workspacePath(plan)
	if err := os.MkdirAll(ws, 0o755); err != nil {
		return "", fmt.Errorf("create workspace: %w", err)
	}

	wait := time.Duration(a.cfg.BuildLockWaitSec) * time.Second
	lock, err := AcquireLock(a.lockPath(plan), wait)
	if err != nil {
		return "", fmt.Errorf("workspace lock %s: %w", plan.StreamKey, err)
	}
	defer func() { _ = lock.Release() }()

	// Fast path: another slot on this node already built this exact tree with
	// this exact build recipe. A changed compile_cmd / build_cores must rebuild
	// even when the source tree (tree_hash) is unchanged.
	if marker, ok := readMarker(ws); ok &&
		marker.TreeHash == plan.TreeHash &&
		marker.BuildFingerprint == plan.BuildFingerprint {
		log.Printf("build: reusing workspace %s for tree %s (build %s)",
			ws, shortHash(plan.TreeHash), shortHash(plan.BuildFingerprint))
		touchLastUsed(ws)
		return ws, nil
	}

	archive, err := a.fetchSnapshot(ctx, plan.TreeHash, snapshotPath)
	if err != nil {
		return ws, err
	}
	// Unique per attempt: two streams (or two concurrent slots) may unpack the
	// same tree hash at the same time and must never share a temp directory.
	tmpRoot := filepath.Join(a.cfg.WorkDir, "tmp")
	if err := os.MkdirAll(tmpRoot, 0o755); err != nil {
		return ws, err
	}
	extractDir, err := os.MkdirTemp(tmpRoot, "src-"+shortHash(plan.TreeHash)+"-")
	if err != nil {
		return ws, err
	}
	defer func() { _ = os.RemoveAll(extractDir) }()
	if err := extractTarZst(archive, extractDir); err != nil {
		return ws, fmt.Errorf("extract snapshot: %w", err)
	}

	stats, err := syncTree(extractDir, ws, plan.PreservePaths)
	if err != nil {
		return ws, fmt.Errorf("sync workspace: %w", err)
	}
	log.Printf("build: synced %s into %s (%s)", shortHash(plan.TreeHash), ws, stats)

	if err := a.runCompile(ctx, slotID, ws, plan); err != nil {
		return ws, err
	}
	if err := writeMarker(ws, plan.TreeHash, plan.BuildFingerprint); err != nil {
		log.Printf("build: cannot write marker: %v", err)
	}
	touchLastUsed(ws)
	a.pruneWorkspaces(plan.RepoID, ws)
	a.pruneAllWorkspaces(ws)
	return ws, nil
}

func shortHash(h string) string {
	if len(h) > 12 {
		return h[:12]
	}
	return h
}

func (a *Agent) fetchSnapshot(ctx context.Context, treeHash, objectPath string) (string, error) {
	cacheDir := filepath.Join(a.cfg.WorkDir, "cache", "snapshots")
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return "", err
	}
	local := filepath.Join(cacheDir, treeHash+".tar.zst")
	if info, err := os.Stat(local); err == nil && info.Size() > 0 {
		return local, nil
	}
	if objectPath == "" {
		return "", fmt.Errorf("no snapshot path for tree %s", shortHash(treeHash))
	}
	// Unique temp file: several slots may fetch the same tree concurrently.
	tmpFile, err := os.CreateTemp(cacheDir, treeHash+".*.part")
	if err != nil {
		return "", err
	}
	tmp := tmpFile.Name()
	_ = tmpFile.Close()
	defer func() { _ = os.Remove(tmp) }()

	dlCtx, cancel := context.WithTimeout(ctx, 15*time.Minute)
	defer cancel()
	if err := a.client.DownloadObject(dlCtx, objectPath, tmp); err != nil {
		return "", fmt.Errorf("download snapshot: %w", err)
	}
	if err := os.Rename(tmp, local); err != nil {
		// Another slot won the race and the cache entry already exists.
		if _, statErr := os.Stat(local); statErr != nil {
			return "", err
		}
	}
	return local, nil
}

// runCompile executes BuildPlan.compile_cmd inside the workspace.
func (a *Agent) runCompile(ctx context.Context, slotID, ws string, plan BuildPlan) error {
	if len(plan.CompileCmd) == 0 {
		return nil
	}
	// Memory-aware parallelism: eva nodes compile at full width, the 16 GiB
	// desktop never forks more compilers than it can hold.
	jobs := a.effectiveJobs(plan)
	resolved := make([]string, len(plan.CompileCmd))
	for i, part := range plan.CompileCmd {
		resolved[i] = substitute(part, ws, ws, "")
	}
	plan.CompileCmd = substituteJobs(resolved, jobs)
	log.Printf("build: %s uses -j%d (build_cores=%d, mem-aware)", shortHash(plan.TreeHash), jobs, plan.BuildCores)
	logDir := filepath.Join(ws, ".nsaas")
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		return err
	}
	logPath := filepath.Join(logDir, "build.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		return err
	}
	defer logFile.Close()

	env := os.Environ()
	for k, v := range plan.Env {
		env = append(env, k+"="+v)
	}
	env = append(env, "NSAAS_WORKSPACE="+ws, "NSAAS_SLOT_ID="+slotID, "NSAAS_TREE_HASH="+plan.TreeHash)

	cmd := exec.CommandContext(ctx, plan.CompileCmd[0], plan.CompileCmd[1:]...) //nolint:gosec
	cmd.Dir = ws
	cmd.Env = env
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = sysProcAttr()

	timeout := time.Duration(a.cfg.BuildTimeoutSec) * time.Second
	if timeout <= 0 {
		timeout = time.Hour
	}
	timer := time.AfterFunc(timeout, func() {
		log.Printf("build: timeout after %s, killing process group", timeout)
		killProcessGroup(cmd.Process.Pid)
	})
	defer timer.Stop()

	started := time.Now()
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start build: %w", err)
	}
	runErr := cmd.Wait()
	elapsed := time.Since(started).Round(time.Millisecond)
	a.uploadBuildLog(ws, plan, logPath)
	if runErr != nil {
		tail := tailFile(logPath, 40)
		log.Printf("build: FAILED in %s: %v\n%s", elapsed, runErr, tail)
		return fmt.Errorf("build failed after %s: %w", elapsed, runErr)
	}
	log.Printf("build: ok in %s (%s)", elapsed, logPath)
	return nil
}

// uploadBuildLog ships .nsaas/build.log to the object store so the compile
// step is inspectable without SSHing into the worker.
func (a *Agent) uploadBuildLog(ws string, plan BuildPlan, logPath string) {
	// One object per (repo, stream, profile, node, tree): every worker uploads
	// its own compile log instead of overwriting a shared path.
	objectPath := buildLogObjectPath(a.cfg.NodeID, plan)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := a.client.UploadObject(ctx, objectPath, logPath); err != nil {
		log.Printf("build: upload log failed: %v", err)
	}
}

func tailFile(path string, lines int) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	parts := strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
	if len(parts) > lines {
		parts = parts[len(parts)-lines:]
	}
	return strings.Join(parts, "\n")
}

// syncTree copies only content-changed files from src to dst, deletes files
// that disappeared from src, and never touches preserved build directories.
func syncTree(src, dst string, preserve []string) (SyncStats, error) {
	stats := SyncStats{}
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return stats, err
	}
	present := map[string]struct{}{}

	err := filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, relErr := filepath.Rel(src, path)
		if relErr != nil {
			return relErr
		}
		rel = filepath.ToSlash(rel)
		if rel == "." {
			return nil
		}
		if isPreserved(rel, preserve) {
			return nil
		}
		if info.IsDir() {
			return os.MkdirAll(filepath.Join(dst, rel), 0o755)
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		present[rel] = struct{}{}

		target := filepath.Join(dst, rel)
		equal, cmpErr := sameContent(path, target)
		if cmpErr != nil {
			return cmpErr
		}
		if equal {
			stats.Unchanged++
			return nil
		}
		if err := copyFile(path, target); err != nil {
			return err
		}
		stats.Copied++
		return nil
	})
	if err != nil {
		return stats, err
	}

	// Remove files that vanished from the snapshot.
	var stale []string
	walkErr := filepath.Walk(dst, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, relErr := filepath.Rel(dst, path)
		if relErr != nil {
			return relErr
		}
		rel = filepath.ToSlash(rel)
		if rel == "." {
			return nil
		}
		if isPreserved(rel, preserve) {
			if info.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if rel == ".nsaas" || strings.HasPrefix(rel, ".nsaas/") {
			if info.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if info.IsDir() {
			return nil
		}
		if _, ok := present[rel]; !ok {
			stale = append(stale, path)
		}
		return nil
	})
	if walkErr != nil {
		return stats, walkErr
	}
	sort.Strings(stale)
	for _, path := range stale {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return stats, err
		}
		stats.Removed++
	}
	pruneEmptyDirs(dst, preserve)
	return stats, nil
}

func isPreserved(rel string, preserve []string) bool {
	for _, p := range preserve {
		p = strings.Trim(strings.TrimSpace(p), "/")
		p = strings.TrimSuffix(p, "/**")
		if p == "" {
			continue
		}
		if strings.ContainsAny(p, "*?[") {
			if ok, err := path.Match(p, rel); err == nil && ok {
				return true
			}
			continue
		}
		if rel == p || strings.HasPrefix(rel, p+"/") {
			return true
		}
	}
	return false
}

func sameContent(a, b string) (bool, error) {
	ai, err := os.Stat(a)
	if err != nil {
		return false, nil
	}
	bi, err := os.Stat(b)
	if err != nil {
		return false, nil
	}
	if ai.Size() != bi.Size() {
		return false, nil
	}
	ah, err := hashFile(a)
	if err != nil {
		return false, err
	}
	bh, err := hashFile(b)
	if err != nil {
		return false, err
	}
	return ah == bh, nil
}

func hashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func copyFile(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	tmp := dst + ".nsaas-tmp"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, info.Mode().Perm())
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, dst)
}

func pruneEmptyDirs(root string, preserve []string) {
	var dirs []string
	_ = filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil
		}
		rel, relErr := filepath.Rel(root, path)
		if relErr != nil || rel == "." {
			return nil
		}
		rel = filepath.ToSlash(rel)
		if !info.IsDir() {
			return nil
		}
		if isPreserved(rel, preserve) || rel == ".nsaas" || strings.HasPrefix(rel, ".nsaas/") {
			return filepath.SkipDir
		}
		dirs = append(dirs, path)
		return nil
	})
	sort.Sort(sort.Reverse(sort.StringSlice(dirs)))
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err == nil && len(entries) == 0 {
			_ = os.Remove(dir)
		}
	}
}

// ---- build markers / LRU -----------------------------------------------

func markerPath(ws string) string { return filepath.Join(ws, ".nsaas", "build.json") }

func readMarker(ws string) (buildMarker, bool) {
	raw, err := os.ReadFile(markerPath(ws))
	if err != nil {
		return buildMarker{}, false
	}
	var marker buildMarker
	if err := json.Unmarshal(raw, &marker); err != nil {
		return buildMarker{}, false
	}
	return marker, true
}

func writeMarker(ws, treeHash, buildFingerprint string) error {
	dir := filepath.Join(ws, ".nsaas")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	payload, _ := json.Marshal(buildMarker{
		TreeHash:         treeHash,
		BuildFingerprint: buildFingerprint,
		BuiltAt:          time.Now().UTC().Format(time.RFC3339),
	})
	tmp := markerPath(ws) + ".tmp"
	if err := os.WriteFile(tmp, payload, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, markerPath(ws))
}

func touchLastUsed(ws string) {
	dir := filepath.Join(ws, ".nsaas")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return
	}
	path := filepath.Join(dir, "last_used")
	now := time.Now()
	_ = os.WriteFile(path, []byte(now.UTC().Format(time.RFC3339)), 0o644)
	_ = os.Chtimes(path, now, now)
}

// pruneWorkspaces enforces max_build_streams per repo, evicting the least
// recently used workspace (never the one just built).
func (a *Agent) pruneWorkspaces(repoID, keep string) {
	maxStreams := a.cfg.MaxBuildStreams
	if maxStreams <= 0 {
		return
	}
	base := filepath.Join(a.cfg.WorkDir, "workspaces", sanitizeSegment(repoID))
	type entry struct {
		path string
		used time.Time
	}
	var entries []entry
	streams, err := os.ReadDir(base)
	if err != nil {
		return
	}
	for _, stream := range streams {
		if !stream.IsDir() {
			continue
		}
		profiles, err := os.ReadDir(filepath.Join(base, stream.Name()))
		if err != nil {
			continue
		}
		for _, profile := range profiles {
			if !profile.IsDir() {
				continue
			}
			path := filepath.Join(base, stream.Name(), profile.Name())
			entries = append(entries, entry{path: path, used: lastUsed(path)})
		}
	}
	if len(entries) <= maxStreams {
		return
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].used.After(entries[j].used) })
	for _, victim := range entries[maxStreams:] {
		if victim.path == keep {
			continue
		}
		log.Printf("build: LRU evicting workspace %s (last used %s)", victim.path, victim.used.Format(time.RFC3339))
		if err := os.RemoveAll(victim.path); err != nil {
			log.Printf("build: eviction failed: %v", err)
			continue
		}
		// Drop the now-empty <stream> directory as well.
		if err := os.Remove(filepath.Dir(victim.path)); err == nil {
			log.Printf("build: removed empty stream dir %s", filepath.Dir(victim.path))
		}
	}
}

func lastUsed(ws string) time.Time {
	if info, err := os.Stat(filepath.Join(ws, ".nsaas", "last_used")); err == nil {
		return info.ModTime()
	}
	if info, err := os.Stat(ws); err == nil {
		return info.ModTime()
	}
	return time.Time{}
}

// effectiveJobs caps compiler parallelism by cores, adapter request and RAM.
func (a *Agent) effectiveJobs(plan BuildPlan) int {
	usableCPU := runtime.NumCPU() - a.cfg.ReserveCPU
	if usableCPU < 1 {
		usableCPU = 1
	}
	a.mu.Lock()
	busyCPU := len(a.builds) // other in-flight builds
	var busyMem int64
	for _, build := range a.builds {
		busyMem += build.MemMB
	}
	for _, slot := range a.running {
		busyCPU++
		busyMem += slot.MemMB
	}
	a.mu.Unlock()

	availCPU := usableCPU - busyCPU
	if availCPU < 1 {
		availCPU = 1
	}

	_, availMB, err := readMemory()
	if err != nil || availMB <= 0 {
		availMB = int64(usableCPU) * 2048
	}
	availMB -= a.cfg.ReserveMemMB + busyMem
	if availMB < 0 {
		availMB = 0
	}
	memJobs := int(availMB / 1536)
	if memJobs < 1 {
		memJobs = 1
	}

	want := plan.BuildCores
	if want <= 0 {
		want = 1
	}
	jobs := want
	if availCPU < jobs {
		jobs = availCPU
	}
	if memJobs < jobs {
		jobs = memJobs
	}
	if jobs > 64 {
		jobs = 64
	}
	if jobs < 1 {
		jobs = 1
	}
	return jobs
}

var jobFlag = regexp.MustCompile(`-j\s*[0-9]+`)

// substituteJobs expands {JOBS} and rewrites existing -jN flags.
func substituteJobs(cmd []string, jobs int) []string {
	out := make([]string, len(cmd))
	for i, part := range cmd {
		text := strings.ReplaceAll(part, "{JOBS}", strconv.Itoa(jobs))
		text = jobFlag.ReplaceAllString(text, "-j"+strconv.Itoa(jobs))
		out[i] = text
	}
	return out
}

// pruneAllWorkspaces enforces max_total_workspaces across every project.
func (a *Agent) pruneAllWorkspaces(keep string) {
	maxTotal := a.cfg.MaxTotalWorkspaces
	if maxTotal <= 0 {
		return
	}
	base := filepath.Join(a.cfg.WorkDir, "workspaces")
	repos, err := os.ReadDir(base)
	if err != nil {
		return
	}
	type entry struct {
		path string
		used time.Time
	}
	var entries []entry
	for _, repo := range repos {
		if !repo.IsDir() {
			continue
		}
		streams, err := os.ReadDir(filepath.Join(base, repo.Name()))
		if err != nil {
			continue
		}
		for _, stream := range streams {
			if !stream.IsDir() {
				continue
			}
			profiles, err := os.ReadDir(filepath.Join(base, repo.Name(), stream.Name()))
			if err != nil {
				continue
			}
			for _, profile := range profiles {
				if !profile.IsDir() {
					continue
				}
				path := filepath.Join(base, repo.Name(), stream.Name(), profile.Name())
				entries = append(entries, entry{path: path, used: lastUsed(path)})
			}
		}
	}
	if len(entries) <= maxTotal {
		return
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].used.After(entries[j].used) })
	for _, victim := range entries[maxTotal:] {
		if victim.path == keep {
			continue
		}
		log.Printf("build: global LRU evicting %s (last used %s)", victim.path, victim.used.Format(time.RFC3339))
		if err := os.RemoveAll(victim.path); err != nil {
			log.Printf("build: global eviction failed: %v", err)
			continue
		}
		streamDir := filepath.Dir(victim.path)
		_ = os.Remove(streamDir)
		_ = os.Remove(filepath.Dir(streamDir))
	}
}
