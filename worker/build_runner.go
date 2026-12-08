package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"
)

// handleRunBuild compiles the snapshot once on this node and publishes the
// artifact for every other worker that needs it (builder_distribute).
func (a *Agent) handleRunBuild(ctx context.Context, payload RunBuildPayload) {
	buildID := payload.BuildHash
	if buildID == "" {
		log.Printf("RUN_BUILD without build_hash; ignoring")
		return
	}
	a.mu.Lock()
	a.builds[buildID] = &buildJob{BuildHash: buildID, Cores: payload.Cores, MemMB: payload.MemMB}
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		delete(a.builds, buildID)
		a.mu.Unlock()
	}()

	logObject := buildLogObjectPath(a.cfg.NodeID, payload.BuildPlan)

	fail := func(message string) {
		log.Printf("build %s FAILED: %s", shortHash(buildID), message)
		evCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		ev := BuildEvent{
			BuildHash: buildID,
			State:     "BUILD_FAILED",
			Message:   message,
			LogPath:   logObject,
		}
		if err := a.client.SendBuildEvent(evCtx, a.cfg.NodeID, ev); err != nil {
			log.Printf("build %s: report failed: %v", shortHash(buildID), err)
		}
	}

	if len(payload.BuildPlan.CompileCmd) == 0 {
		fail("build plan has no compile_cmd")
		return
	}
	if len(payload.BuildPlan.ArtifactGlobs) == 0 {
		fail("build plan has no artifact_globs")
		return
	}

	workspace, err := a.prepareWorkspace(ctx, "build-"+shortHash(buildID), payload.BuildPlan, payload.SnapshotPath)
	if err != nil {
		fail(err.Error())
		return
	}

	files, err := collectFiles(workspace, payload.BuildPlan.ArtifactGlobs)
	if err != nil {
		fail("collect artifact files: " + err.Error())
		return
	}
	if len(files) == 0 {
		fail(fmt.Sprintf("no files matched artifact_globs %v", payload.BuildPlan.ArtifactGlobs))
		return
	}

	archive := filepath.Join(a.cfg.WorkDir, "out", "artifact_"+shortHash(buildID)+".tar.zst")
	if _, err := writeTarZst(archive, workspace, files); err != nil {
		fail("package artifact: " + err.Error())
		return
	}

	objectPath := "artifacts/" + buildID + ".tar.zst"
	upCtx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	if err := a.client.UploadObject(upCtx, objectPath, archive); err != nil {
		fail("upload artifact: " + err.Error())
		return
	}

	log.Printf("build %s READY -> %s (%d files)", shortHash(buildID), objectPath, len(files))
	evCtx, evCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer evCancel()
	ev := BuildEvent{
		BuildHash:  buildID,
		State:      "BUILD_SUCCEEDED",
		ObjectPath: objectPath,
		LogPath:    logObject,
	}
	if err := a.client.SendBuildEvent(evCtx, a.cfg.NodeID, ev); err != nil {
		log.Printf("build %s: report failed: %v", shortHash(buildID), err)
	}
}

// ensureArtifact downloads, extracts and caches a prebuilt artifact directory.
func (a *Agent) ensureArtifact(ctx context.Context, buildHash, objectPath string) (string, error) {
	if buildHash == "" || objectPath == "" {
		return "", nil
	}
	dir := filepath.Join(a.cfg.WorkDir, "artifacts", sanitizeSegment(buildHash))
	ready := filepath.Join(dir, ".nsaas", "ready")
	if _, err := os.Stat(ready); err == nil {
		touchArtifactLastUsed(dir)
		return dir, nil
	}

	lock, err := AcquireLock(
		filepath.Join(a.cfg.WorkDir, "locks", "artifacts", sanitizeSegment(buildHash)+".lock"),
		time.Duration(a.cfg.BuildLockWaitSec)*time.Second,
	)
	if err != nil {
		return "", fmt.Errorf("artifact lock: %w", err)
	}
	defer func() { _ = lock.Release() }()

	// Another slot may have finished while we waited.
	if _, err := os.Stat(ready); err == nil {
		return dir, nil
	}

	cacheDir := filepath.Join(a.cfg.WorkDir, "cache", "artifacts")
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return "", err
	}
	local := filepath.Join(cacheDir, sanitizeSegment(buildHash)+".tar.zst")
	if _, err := os.Stat(local); err != nil {
		tmpFile, err := os.CreateTemp(cacheDir, sanitizeSegment(buildHash)+".*.part")
		if err != nil {
			return "", err
		}
		tmp := tmpFile.Name()
		_ = tmpFile.Close()
		defer func() { _ = os.Remove(tmp) }()
		dlCtx, cancel := context.WithTimeout(ctx, 15*time.Minute)
		defer cancel()
		if err := a.client.DownloadObject(dlCtx, objectPath, tmp); err != nil {
			return "", fmt.Errorf("download artifact: %w", err)
		}
		if err := os.Rename(tmp, local); err != nil {
			if _, statErr := os.Stat(local); statErr != nil {
				return "", err
			}
		}
	}

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	if err := extractTarZst(local, dir); err != nil {
		return "", fmt.Errorf("extract artifact: %w", err)
	}
	if err := os.MkdirAll(filepath.Join(dir, ".nsaas"), 0o755); err != nil {
		return "", err
	}
	if err := os.WriteFile(ready, []byte(buildHash+"\n"), 0o644); err != nil {
		return "", err
	}
	touchArtifactLastUsed(dir)
	log.Printf("artifact %s cached at %s", shortHash(buildHash), dir)
	a.gcArtifacts(dir)
	return dir, nil
}

// buildLogObjectPath is the per-node object path of a build log.
func buildLogObjectPath(nodeID string, plan BuildPlan) string {
	return fmt.Sprintf(
		"builds/%s/%s/%s/%s/%s.log",
		sanitizeSegment(plan.RepoID),
		sanitizeSegment(plan.StreamKey),
		sanitizeSegment(plan.BuildProfile),
		sanitizeSegment(nodeID),
		shortHash(plan.TreeHash),
	)
}
