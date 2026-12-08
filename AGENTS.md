# NSaaS Coding Agent Guidelines

You are developing **NSaaS (Network Simulator as a Service)**, a distributed build-and-execution platform for network simulators (`ns-3`, `htsim`, `days`) across heterogeneous machines over Tailscale.

## 1. Mandatory Reading Order (Every Session)
Before modifying any code or running commands, always read:
1. `ARCHITECTURE.md` — Source of truth for domain models, SQLite schema, API contracts, and Gang scheduling protocol.
2. `PROGRESS.md` — Current milestone status, decisions made, and exact next steps.
3. `docs/cluster_probe.md` (once generated in Phase 0) — Real hardware, OS/glibc, disk paths, and network fabrics of this cluster.

## 2. Architectural Invariants (DO NOT VIOLATE)
- **Go Worker must remain simulator-agnostic**: Never hardcode `ns-3`, `htsim`, or `days` logic inside `worker/`. All simulator-specific logic belongs in Python `adapters/` on the Control Plane, which emits declarative `BuildPlan` and `RunPlan` payloads.
- **Process Group Isolation**: Every child build or simulation process launched by the Go Worker MUST run in its own OS process group (`Setpgid: true`). Cancellation, timeout, or `ABORT_GANG` MUST kill the entire process group (`-pgid`) so no zombie processes or leaked ports remain.
- **Strict Stream Isolation**: Worker incremental build workspaces MUST be keyed by `(repo_id, stream_key, build_profile)` and protected by an OS-level `flock(2)` advisory lock so concurrent development from multiple machines/AI accounts never causes build thrashing or race conditions. Take the lock via `golang.org/x/sys/unix.Flock` in the Go Worker — never shell out to the external `flock(1)` command (absent on macOS, present on Linux).
- **Role & Tier Enforcement**:
  - `tier=ephemeral` workers (e.g., laptops, workspace host) MUST NEVER be scheduled into multi-node Gang tasks (`gang_size > 1`).
  - `gang_size > 1` tasks MUST only be co-scheduled onto `tier=stable` nodes sharing the required `fabric` tag. Fabric membership is the sole authority for gang placement; `tier=stable` alone is insufficient.
  - Keep the gang protocol generic over $K \ge 2$. The current cluster tops out at $K = 2$ (`rack-lan` = `node-a` + `node-b`), but neither the scheduler nor `ClusterManifest` may hardcode 2.
- **Fabric Advertising**: Workers must not advertise an interface they cannot actually reach peers on. `node-c` advertises **only `tailscale`** (it is not L2-adjacent to the eva rack). `node-a`/`node-b` advertise `rack-lan` (`198.51.100.0/24`) and `tailscale`. `198.51.100.0/24` on `node-a` is dangling and MUST NEVER be advertised.
- **Disk Watermarks**: The Control Plane Object Store lives at `~/.local/nsaas/store` on `node-a` and MUST refuse writes (HTTP 507) below a 50 GB free-space floor. Every Worker MUST refuse leases below its configured `disk_floor_gb`. No component may assume a separate scratch disk — every node in this cluster has a single root filesystem.
- **Safe Multi-Machine Deployment**: `nsaas cluster deploy` MUST verify via `/api/v1/cluster/version` that the current Git `HEAD` is a fast-forward descendant of the currently deployed commit before pushing binaries or restarting services (unless `--force` is explicitly passed by a human).
- **No Destructive Remote Actions**: Never run `rm -rf` on user directories outside dedicated `~/.local/nsaas` / configured NSaaS storage roots. Never touch system-wide `systemd` unless explicitly instructed; prefer `systemd --user` (Linux) and `launchd` (macOS).

## 3. Repository Layout
```text
~/nsaas/
├── AGENTS.md                 # This file
├── ARCHITECTURE.md           # Full system specification
├── PROGRESS.md               # Living milestone tracker & handoff notes
├── docs/                     # Probe reports, ADRs, runbooks
├── control_plane/            # Python 3.11+ (FastAPI, SQLite WAL, Scheduler, ObjectStore)
├── adapters/                 # Python SimulatorAdapter implementations (ns3, htsim, days, mock)
├── cli/                      # Python Typer CLI (`nsaas`) runnable on any dev node
├── worker/                   # Go static binary (`nsaas-worker`) cross-compiled for Linux/macOS
└── scripts/                  # Cluster probe & helper scripts
```

## 4. Engineering & Verification Standards
- **Python (`control_plane/`, `adapters/`, `cli/`)**:
  - Manage dependencies with `uv` and `pyproject.toml`. Use strict type annotations and Pydantic v2 models for all wire schemas.
  - Every state transition (scheduler, lease reservation, dedup hashing, adapter rendering) must have `pytest` unit tests.
- **Go (`worker/`)**:
  - Zero CGO (`CGO_ENABLED=0`) so cross-compilation (`GOOS=linux GOARCH=amd64`, `GOOS=darwin GOARCH=arm64`) always yields a single static binary.
  - Run `go vet ./...` and `go test -race ./...` before finishing any milestone.
- **Contract Alignment**: Wire JSON schemas between Python Control Plane and Go Worker must match `ARCHITECTURE.md` exactly. Prefer explicit versioned routes (`/api/v1/...`).

## 5. Multi-Account Handoff Protocol
At the end of every working session or milestone:
1. Ensure all tests pass (`pytest` and `go test ./...`).
2. Update `PROGRESS.md` with completed items, verification commands run, known caveats, and the exact next task.
3. Make clean, descriptive Git commits so the next agent on any machine can pick up cleanly.