# NSaaS Progress & Handoff Log

## Current Phase

- **Active**: Milestone 5B — multi-seat collaboration and concurrent mixed-project runs ✅
  completed and verified on a real heterogeneous cluster.
- **Next**: hardening backlog (§ "Next Task").

> **Public-repo note.** This file intentionally contains no addresses, hostnames,
> hardware serials or operator identities. Machine-specific probe reports and the
> internal handoff log live in `docs/private/` (git-ignored) and are never published.

## Reference Deployment (shape only)

A representative NSaaS deployment is a small heterogeneous cluster:

- one **control host** that also runs a worker;
- one or more **stable worker nodes**, at least two of which share a low-latency L2
  fabric (`rack-lan`) usable by multi-node gangs;
- optionally **overlay-only workers** that are reachable but not L2-adjacent to that
  fabric (they can only run single-node work);
- optionally a developer laptop/desktop as an **ephemeral** worker (`tier=ephemeral`,
  never gang-scheduled).

All nodes are also `dev` seats: each has its own checkout of this repository, the
`nsaas` CLI and a distinct `origin_host`.

## Architectural Decisions Log

- **Simulator-agnostic Go worker + Control-Plane adapters.** All simulator-specific
  knowledge (commands, environment, metrics) is rendered by Python adapters into
  declarative `BuildPlan` / `RunPlan` payloads.
- **Roles and tiers.** `tier=ephemeral` nodes are excluded from `gang_size > 1`;
  gangs are placed only on `tier=stable` nodes that share the required `fabric` tag.
- **Fair-share scheduling.** Fewest active slots first, then largest remaining
  headroom, so a small-but-idle node still receives work.
- **Claim-once command queue.** Workers claim commands atomically; a lease has a TTL
  and is retried after a heartbeat timeout.
- **Process-group isolation.** Every build/run runs with `Setpgid`; cancel, timeout and
  gang aborts kill the whole group (`-pgid`).
- **Filtered-set `tree_hash`** with mtime-preserving incremental sync and per-stream
  build workspaces protected by `flock(2)`.
- **`builder_distribute`** builds one artifact per `(tree_hash, sim, profile, env_sig,
  build_fingerprint)` and shares it across ranks/nodes; build resources are declared by
  adapters, not scheduler constants.
- **Gang scheduling** is two-phase (gangs first) with an anti-starvation fabric hold.
- **`repo_id`** is content-independent identity (git origin or host:path hash), never
  the directory name alone; project-specific build/run/report logic lives in `exp.yaml`.
- **GC protects live work by construction** — non-terminal experiments pin their tree,
  unfinished groups pin their `build_hash`, and `BUILDING` artifacts are immune.
- **Build fingerprint** (`sha256(compile_cmd, env, preserve_paths, build_cores)`) keys
  both the worker's fast path and the published `build_hash`, so a recipe-only change
  rebuilds.
- **Snapshot excludes** are generic (`fingerprint.exclude`) and implicitly preserved on
  the worker, so locally generated files never churn configure inputs.
- **Multi-seat source of truth** is an internal bare repository; any seat may deploy.
- **Deploy is worker-aware**: it rebuilds/rolls the Go worker only when `worker/`
  changed and both target binaries are published.
- **`LEASING -> RUNNING` is a compare-and-set**; concurrent gang acks must never
  enqueue a second `START_SLOT`.
- **A restarted Control Plane gets one heartbeat window of grace** before reaping
  nodes, and shuts down with a short graceful timeout so worker long-polls cannot keep
  the old scheduler alive.

## Completed Milestones

### Phase 0 — Cluster probe & bootstrap ✅
Read-only probe of OS/glibc/toolchain/fabric/disk on every machine (report kept
private), repo skeleton and manifests. See `docs/cluster_probe.example.md` for the
fields a probe must capture.

### Milestone 1 — Core skeleton + `mock` E2E ✅
SQLite WAL, object store, token auth, lease state machine, Go worker, CLI, guarded
deployment. Multi-machine `mock` matrix across three workers; cancel kills process
groups; heartbeat timeout requeues work; pause/resume.

### Milestone 2 — Codebase → build → run ✅
Snapshots with dedup, incremental per-stream workspaces, `run_hash` result cache, and
`cmake` / `ns3` / `htsim` adapters. A one-file edit recompiles only the affected
translation units and relinks.

### Milestone 3 — Gang scheduling + `builder_distribute` + `days` ✅
Single-flight builds shared by both ranks, atomic K-node leases with probed ports and a
`ClusterManifest`, linked-fate abort on crash/node loss, retry/recovery, and a K=2
`rack-lan` gang sustaining multi-GiB/s transfers on the fast fabric.

### Milestone 4 — Production ops ✅
`nsaas cluster deploy` with a fast-forward + clean-tree guard and per-node rolling
upgrade, `nsaas join` service installer (systemd user / launchd), single-file web
dashboard, live log streaming, GC with live-work protection, CSV/Parquet aggregation.

### Milestone 5A — Multi-project isolation & onboarding ✅
Content-independent `repo_id`, declarative `build` / `run` / `metrics_extract` hooks,
per-project fingerprint excludes, global workspace LRU (`max_total_workspaces`),
memory-aware compile parallelism, and the first foreign ns-3/CCL project onboarded
without touching NSaaS code.

### Milestone 5A.1 — Audit fixes ✅
Build fingerprint end-to-end; generic snapshot excludes preserved on the worker;
non-destructive worker-config merge on deploy (`--reset-worker-config` to force);
`setup_cmd` / `teardown_cmd` timeouts with abort semantics.

### Milestone 5B — Multi-seat collaboration + mixed run ✅
- Internal bare repository as shared `origin`; each node is an independent `dev` seat.
- `nsaas ls` (filters + `done/cached/fail/total` progress) and `nsaas doctor`
  (config, auth, git relation, disk, local worker service).
- Worker-aware incremental deploy: Python-only changes ship from seats without Go.
- Three seats ran three different projects concurrently (`--no-cache`): an ns-3 sweep,
  a `days` job with two K=2 `rack-lan` gangs, and a CMake project plus an incremental
  re-submission (1 translation unit + 2 links in ~70 ms).
- Fabric hold demonstrated: both gangs stayed `PENDING` for ~3¾ minutes under a
  48-core ns-3 peak (hundreds of `fabric hold this tick` lines), then started on the
  fabric pair and transferred 128 MiB at ~2.4 GiB/s per rank.
- Workspace caps held (2 workspaces on the small node after global LRU eviction), no
  OOM kills, disks stayed above their floors and `repo_id` trees stayed isolated.

## Verification (every milestone)

```sh
uv run pytest -q                     # 148 passed
uv run ruff check .                  # clean
cd worker && gofmt -l . && go vet ./... && go test -race ./...
```

## Known Caveats

- Worker-local slot directories are removed after a successful upload; post-mortem
  data exists only for the newest `keep_failed_slots` failures.
- Live logs are JSON chunks (≤64 KiB); very high-volume traces would need a binary
  channel and backpressure.
- The dashboard lists the 50 most recent experiments and has no pagination.
- The GC watermark path deletes oldest-first and can overshoot the floor by one large
  object.
- `nsaas join` on macOS installs a user LaunchAgent; re-joining is required after a
  `bootout`.
- `nsaas cluster deploy` rewrites the control-plane unit file; hand-edited
  `systemd --user` overrides are replaced.
- On the seat that is also the control host, the deploy resets its checkout to the
  deployed commit (rsync skips `.git`).

## Next Task (hardening backlog)

1. Redeliver claimed-but-unexecuted `RESERVE_LEASE` / `RUN_BUILD` commands on worker
   re-registration (today the lease TTL recovers them).
2. Artifact/snapshot GC metrics in the dashboard and `nsaas gc --watch`.
3. Live-log backpressure: drop-oldest policy or a per-slot byte budget.
4. `nsaas join` for Windows/WSL and `nsaas doctor --json` for machine-readable checks.
5. Parquet partitioning by experiment for very large sweeps.
