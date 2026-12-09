# NSaaS Architecture Specification

## 1. System Overview & Node Topology

NSaaS separates **machine identity** from **functional roles**. Any machine in the Tailscale mesh can join the cluster with one or more roles, enabling multi-machine, multi-AI-account development without coupling to a single gateway or laptop.

### 1.1 Node Roles & Tiers
| Role | Cardinality | Description |
| :--- | :--- | :--- |
| `control` | 1 (always-on) | Runs Gateway API (FastAPI), SQLite WAL state store, Gang Scheduler, Object Store. Default host: `node-a`. |
| `dev` | N (any OS) | Runs `nsaas` CLI. Can submit source snapshots, monitor logs, pull results, and deploy framework updates. May sleep/disconnect freely. Every node in this cluster is also a `dev` seat (own checkout + `~/.nsaas/config.yaml`), and experiments record the submitting seat as `origin_host`. |
| `worker` | N (Linux/macOS) | Runs `nsaas-worker` (Go static binary). Reports hardware metrics, executes builds, and runs simulation slots. |

Workers are further classified by **`tier`**:
- **`stable`**: Always-on servers/desktops (e.g., `node-a`, `node-b`, `node-c`). Eligible for long jobs, shared builds, and multi-node Gang tasks (`gang_size > 1`).
- **`ephemeral`**: Laptops/workstations (e.g., workspace host). Supports `nsaas worker pause/resume`. Eligible **only** for `gang_size == 1` tasks; tasks auto-reschedule if the node disconnects.

### 1.2 Network Planes
- **Control Plane Network**: Tailscale mesh (`control_addr`, e.g., `http://node-a:8080`). Used for heartbeats, leases, artifact transfer, and log streaming. Auth via static cluster bearer token (`Authorization: Bearer <token>`).
- **Data Plane Fabrics**: Named network interfaces reported by each worker (e.g., `fabrics: {"rack-lan": "198.51.100.10", "tailscale": "100.x.y.z"}`). Multi-node `days` Gang jobs require all assigned workers to share the specified `fabric` tag (e.g., `rack-lan` between `node-a` and `node-b`).

#### 1.2.1 Fabric Registry (current physical cluster)
| Fabric tag | Members | Addresses | Link | Gang-eligible |
| :--- | :--- | :--- | :--- | :--- |
| `rack-lan` | `node-a`, `node-b` | `198.51.100.1`, `198.51.100.2` | 100 GbE | **yes** (`gang_size > 1`) |
| `tailscale` | all nodes | `100.x.y.z` | DERP relay / direct | no (control plane only) |

Enforced rules (see `docs/cluster_probe.md` for the measurements behind them):
- `node-a` / `node-b` advertise **`rack-lan` + `tailscale`**.
- `node-c` advertises **only `tailscale`** — it is not L2-adjacent to the eva rack, so it must never be gang-scheduled. A `tier=stable` node with no shared fabric is still filtered out by `required_fabric in fabrics`.
- **`198.51.100.0/24` is dangling** (`node-a` port B has no linked peer on `node-b`) and MUST NEVER be advertised as a fabric.
- Fabric tags are the *only* authority for gang placement; `tier` never overrides a missing fabric.

### 1.3 Object Store & Disk Watermarks
- The authoritative Object Store lives on the Control Plane host (`node-a`) at `~/.local/nsaas/store`, content-addressed by relative path (`snapshots/`, `artifacts/`, `results/`, `logs/`).
- The Control Plane enforces a **50 GB free-space floor** (`NSAAS_STORE_FLOOR_GB`, default `50`) before accepting any object write; it answers `507 Insufficient Storage` below the floor.
- Every Worker enforces its own configurable **`disk_floor_gb`** (default `50`, `15` on `node-c`) before accepting a lease, and reports `disk_free_gb` in its heartbeat so the scheduler can filter on it.
- Because every node in this cluster has a single root filesystem, no component may assume a separate scratch volume.

### 1.4 Build Workspace Locking
Incremental build workspaces are protected by an **OS-level `flock(2)`** advisory lock taken in the Go Worker (`golang.org/x/sys/unix.Flock`, `LOCK_EX`). The worker MUST NOT shell out to the external `flock(1)` command: it is absent on macOS, while the syscall is portable across Linux and Darwin. The lock file is `<workspace>/.nsaas.lock`; a lock that cannot be acquired within the configured wait budget causes the attempt to fail with a retryable error rather than corrupting the workspace.

---

## 2. Core Domain Model: Codebase → Build → Run

Every experiment moves through three immutable, content-addressed stages:

```text
[SourceSnapshot] ──(BuildPlan)──> [BuildArtifact] ──(Scheduler)──> [Experiment -> TaskGroup -> TaskSlot]
 repo + tree_hash                  sim + tree_hash                  artifact + canonical_config + seed
 + stream_key                      + profile + env_sig              + gang_size + fabric
```

### 2.1 Codebase Layer (`SourceSnapshot`)
- Researchers edit simulator source code continuously without committing every test.
- `nsaas submit --repo <dir>` walks the tree with the adapter's `FingerprintSpec` (include/exclude globs) and computes
  `tree_hash = sha256( sorted(relpath, size, sha256(content)) )` over that filtered file set. Because the walk reads the
  working tree, it covers Git-tracked files, uncommitted modifications **and** untracked source files by construction.
  Always excluded: `.git/`, `build/`, `cmake-cache/`, `target/`, `__pycache__/`, object/archive files and result traces;
  adapters add their own patterns (e.g. ns-3 excludes `*.pcap` / `*.xml`).
- Packs the same filtered set into `snapshots/<tree_hash>.tar.zst` (deterministic tar, fixed mtime/ownership) and uploads
  it only if `POST /api/v1/snapshots/check` reports it missing — identical sources are "uploaded" in one round trip.
- Records provenance: `origin_host`, `origin_path`, `git_branch`, `git_commit`, optional `snapshots/<tree_hash>.dirty.patch`
  (`git diff HEAD --binary -- .`, scoped to the repo root), and **`stream_key`** (default `<origin_host>:<git_branch>`,
  overridable via `--stream`).
- **`repo_id` is globally unique.** It comes from `exp.yaml: repo_id`, else `sha256(git remote get-url origin ||
  host:path)[:8]` prefixed with the directory name (e.g. `ns-3-dev-1a2b3c4d`). Two machines may both keep a checkout in
  `~/ns-3-dev` without sharing a build workspace. Root-level `nsaas_*.yaml` specs are **excluded** from the snapshot, so
  editing the experiment file never changes `tree_hash`.

### 2.2 Build Layer (`BuildStrategy` & `BuildArtifact`)
Two build strategies are supported per adapter:
1. **`on_worker_incremental`** (Default for `cmake`, `ns-3`, `htsim`):
   - Worker fetches `snapshots/<tree_hash>.tar.zst` (cached locally under `<work_dir>/cache/snapshots/`, unique temp
     files so concurrent slots can fetch the same tree safely).
   - Workspace layout: `<work_dir>/workspaces/<repo_id>/<stream_key>/<build_profile>/`; the advisory lock lives outside the
     workspace at `<work_dir>/locks/<repo_id>/<stream_key>.<build_profile>.lock` so a sync can never delete it.
   - Acquires an exclusive `flock(2)` (`golang.org/x/sys/unix.Flock`, `LOCK_EX`, retried up to `build_lock_wait_sec`), then:
     1. short-circuits when `.nsaas/build.json` already names this `tree_hash` (another slot on this node built it),
     2. extracts the snapshot into a **per-attempt unique** temp directory and merges it into the workspace by comparing
        size + SHA-256 per file — unchanged files keep their inode and **mtime** (so Ninja/CMake do not rebuild them),
     3. deletes files that disappeared from the snapshot, never touching `preserve_paths`,
     4. runs `BuildPlan.compile_cmd` in the workspace (process group isolated, `Pdeathsig=SIGKILL` on Linux) and uploads
        the log to `builds/<repo>/<stream>/<profile>/<node>/<tree>.log`.
   - LRU: after a build, workspaces under `<repo_id>` are pruned to `max_build_streams` (3 on node-a/node-b, 1 on
     node-c), least-recently-used first, never the workspace just built. A second, **global** pass enforces
     `max_total_workspaces` across *all* projects (6 on node-a/node-b, 2 on node-c) so many small projects cannot
     fill a disk together.
   - **Build fingerprint**: alongside `tree_hash`, the Control Plane derives
     `build_fingerprint = sha256(compile_cmd, env, preserve_paths, build_cores)` and both the worker's
     `.nsaas/build.json` fast path and the `builder_distribute` `build_hash` key on it, so changing only the build
     recipe recompiles/re-builds.
   - **Excluded generated files** (`exp.yaml: fingerprint.exclude`) are left out of `tree_hash` *and* implicitly
     preserved on the worker, so code generated by `pre_build_cmd` never churns the configure inputs.
   - **Memory-aware parallelism**: adapters emit `-j {JOBS}`. Before compiling, the worker computes
     `min(build_cores, usable_cpus, usable_mem_mb // 1536)` and rewrites `{JOBS}` (and any literal `-jN`). eva nodes
     compile at full width; the 16 GiB desktop uses ~3-5 jobs while building ns-3 and never OOMs.
2. **`builder_distribute`** (Default for `days` Rust release builds):
   - Control Plane selects one high-CPU `stable` worker matching `(os, arch, libc_sig)` to compile once.
   - Worker packages binary output into `artifact_<build_hash>.tar.zst` and uploads to Object Store.
   - Other homogeneous workers download the prebuilt artifact directly.

   **Single-flight build coordination** (Control Plane):
   - `env_sig = <os>/<arch>/<libc_sig>` of the chosen worker set;
     `build_hash = sha256(tree_hash + sim_type + build_profile + env_sig)`.
   - `artifacts` row lookup:
     - `READY` → the group proceeds straight to leasing and `START_SLOT` carries `artifact_object_path`;
     - `BUILDING` → the group stays `PENDING`; **no second build is triggered**;
     - missing → `INSERT OR IGNORE` a `BUILDING` row (this insert *is* the single-flight claim), reserve
       `BUILD_CORES`/`BUILD_MEM_MB` on the builder and enqueue `RUN_BUILD`. Exactly one caller wins the insert;
     - `FAILED` → every `PENDING` group stamped with that `build_hash` is failed with the build log attached.
   - Worker reports `POST /api/v1/workers/{node}/builds/{build_hash}/event` with `BUILD_SUCCEEDED`
     (`object_path`, `log_path`) or `BUILD_FAILED` (`message`, `log_path`). Success flips the row to `READY` and
     releases the builder reservation in one transaction; failure fails all dependent groups in the same tick.
   - If the builder misses heartbeats while `BUILDING`, the artifact row is deleted so the next tick retries on another
     isomorphic `stable` node.
   - `RUN_BUILD` reuses the M2 workspace (flock + incremental sync + `preserve_paths`), packages
     `artifact_globs` into `artifacts/<build_hash>.tar.zst`, and leaves the compile log at
     `builds/<repo>/<stream>/<profile>/<node>/<tree>.log`.
   - A slot that carries `artifact_object_path` never compiles: the worker caches the artifact under
     `<work_dir>/artifacts/<build_hash>/` (flock-protected extraction) and substitutes `{ARTIFACT_DIR}` in
     `argv`, `cwd` and `env`.

### 2.3 Execution Layer (`Experiment` → `TaskGroup` → `TaskSlot`)
- **`Experiment`**: Top-level user submission expanding a parameter matrix (`exp.yaml`) into $N$ runs.
- **`TaskGroup`**: Atomic unit of simulation scheduling. Represents one logical simulation run with deterministic cache key `run_hash = sha256(sim_type + tree_hash + build_profile + canonical_params_json + seed)`.
  - If a prior `TaskGroup` with the same `run_hash` succeeded (and `--no-cache` is not set), it is marked `CACHED` and skipped.
  - `gang_size == 1` for single-node runs (`ns-3`, `htsim`, single-node `days`).
  - `gang_size == K` for cross-node distributed runs (distributed `days`).
- **`TaskSlot`**: One physical OS process on a specific Worker (`rank = 0 .. K-1`).

---

## 3. SQLite Schema (WAL Mode)

Database lives on the Control Plane (`<data_dir>/nsaas.db`) with `PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON;`.

```sql
CREATE TABLE nodes (
    node_id         TEXT PRIMARY KEY,
    hostname        TEXT NOT NULL,
    roles_json      TEXT NOT NULL,        -- ["control","dev","worker"]
    tier            TEXT NOT NULL,        -- "stable" | "ephemeral"
    status          TEXT NOT NULL,        -- "ONLINE" | "PAUSED" | "OFFLINE"
    os              TEXT NOT NULL,        -- "linux" | "darwin"
    arch            TEXT NOT NULL,        -- "amd64" | "arm64"
    libc_sig        TEXT NOT NULL,        -- e.g., "glibc-2.39" or "darwin"
    control_url     TEXT,                 -- optional callback or tailscale IP
    fabrics_json    TEXT NOT NULL,        -- {"rack-lan": "198.51.100.10", "tailscale": "100.x.y.z"}
    simulators_json TEXT NOT NULL,        -- ["ns3", "htsim", "days", "mock"]
    cpu_total       INTEGER NOT NULL,
    cpu_reserved    INTEGER NOT NULL DEFAULT 0,
    cpu_free        INTEGER NOT NULL,     -- reported live
    mem_total_mb    INTEGER NOT NULL,
    mem_reserved_mb INTEGER NOT NULL DEFAULT 0,
    mem_free_mb     INTEGER NOT NULL,     -- reported live
    disk_free_gb    INTEGER NOT NULL,
    disk_floor_gb   INTEGER NOT NULL DEFAULT 50,  -- reject leases below this
    nice_level      INTEGER NOT NULL DEFAULT 0,   -- applied to slot processes
    agent_version   TEXT NOT NULL,
    last_heartbeat  REAL NOT NULL
);

CREATE TABLE snapshots (
    tree_hash       TEXT PRIMARY KEY,
    repo_id         TEXT NOT NULL,
    sim_type        TEXT NOT NULL,
    stream_key      TEXT NOT NULL,
    origin_host     TEXT NOT NULL,
    origin_path     TEXT NOT NULL,
    git_branch      TEXT,
    git_commit      TEXT,
    object_path     TEXT NOT NULL,        -- relative path in Object Store
    patch_path      TEXT,                 -- optional git diff patch
    created_at      REAL NOT NULL
);

CREATE TABLE artifacts (
    build_hash      TEXT PRIMARY KEY,     -- sha256(tree_hash + sim_type + profile + env_sig)
    tree_hash       TEXT NOT NULL REFERENCES snapshots(tree_hash),
    sim_type        TEXT NOT NULL,
    build_profile   TEXT NOT NULL,
    env_sig         TEXT NOT NULL,        -- "<os>/<arch>/<libc_sig>"
    strategy        TEXT NOT NULL,        -- "on_worker_incremental" | "builder_distribute"
    status          TEXT NOT NULL,        -- "PENDING" | "BUILDING" | "READY" | "FAILED"
    builder_node_id TEXT,
    object_path     TEXT,                 -- populated for builder_distribute
    build_log_path  TEXT,
    reserved_cpu    INTEGER NOT NULL DEFAULT 0,   -- build reservation on the builder
    reserved_mem_mb INTEGER NOT NULL DEFAULT 0,
    created_at      REAL NOT NULL,
    updated_at      REAL NOT NULL
);

CREATE TABLE experiments (
    exp_id          TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    sim_type        TEXT NOT NULL,
    tree_hash       TEXT NOT NULL REFERENCES snapshots(tree_hash),
    stream_key      TEXT NOT NULL,
    build_profile   TEXT NOT NULL,
    spec_yaml       TEXT NOT NULL,
    status          TEXT NOT NULL,        -- "PENDING" | "RUNNING" | "COMPLETED" | "FAILED" | "CANCELLED"
    created_by_host TEXT NOT NULL,
    created_at      REAL NOT NULL,
    finished_at     REAL
);

CREATE TABLE task_groups (
    group_id        TEXT PRIMARY KEY,
    exp_id          TEXT NOT NULL REFERENCES experiments(exp_id),
    run_hash        TEXT NOT NULL,
    params_json     TEXT NOT NULL,
    seed            INTEGER NOT NULL DEFAULT 0,
    gang_size       INTEGER NOT NULL DEFAULT 1,
    cores_per_slot  INTEGER NOT NULL DEFAULT 1,
    mem_mb_per_slot INTEGER NOT NULL DEFAULT 1024,
    required_fabric TEXT,                 -- NULL for gang_size=1; e.g. "rack-lan" for gang_size>1
    required_os     TEXT DEFAULT 'linux',
    status          TEXT NOT NULL,        -- "PENDING"|"LEASING"|"RUNNING"|"SUCCEEDED"|"FAILED"|"CACHED"|"CANCELLED"
    cached_from_id  TEXT,
    build_hash      TEXT,                 -- builder_distribute artifact this group waits on
    metrics_json    TEXT,                 -- extracted structured summary metrics
    retry_count     INTEGER NOT NULL DEFAULT 0,
    max_retries     INTEGER NOT NULL DEFAULT 2,
    created_at      REAL NOT NULL,
    started_at      REAL,
    finished_at     REAL
);

CREATE INDEX idx_task_groups_run_hash ON task_groups(run_hash, status);
CREATE INDEX idx_task_groups_exp_status ON task_groups(exp_id, status);

CREATE TABLE task_slots (
    slot_id         TEXT PRIMARY KEY,
    group_id        TEXT NOT NULL REFERENCES task_groups(group_id),
    rank            INTEGER NOT NULL,
    node_id         TEXT REFERENCES nodes(node_id),
    lease_id        TEXT,
    fabric_ip       TEXT,
    allocated_ports TEXT,                 -- JSON array of ports e.g. [19001]
    status          TEXT NOT NULL,        -- "PENDING"|"RESERVED"|"BUILDING"|"RUNNING"|"SUCCEEDED"|"FAILED"|"ABORTED"
    exit_code       INTEGER,
    result_path     TEXT,                 -- relative path in Object Store
    log_path        TEXT,
    started_at      REAL,
    finished_at     REAL
);

-- Command queue delivered to workers (claimed exactly once per poll).
CREATE TABLE worker_commands (
    command_id      TEXT PRIMARY KEY,
    node_id         TEXT NOT NULL,
    kind            TEXT NOT NULL,        -- RESERVE_LEASE|RELEASE_LEASE|START_SLOT|ABORT_SLOT|RUN_BUILD
    payload_json    TEXT NOT NULL,
    status          TEXT NOT NULL,        -- "PENDING"|"DELIVERED"|"DONE"
    created_at      REAL NOT NULL,
    delivered_at    REAL
);
CREATE INDEX idx_worker_commands_pending ON worker_commands(node_id, status);
```

---

## 4. Simulator Adapter Contract (Python Only)

Adapters live in `adapters/` on the Control Plane (and are imported by CLI for source fingerprinting). Workers never execute Python adapters directly.

```python
class BuildPlan(BaseModel):
    strategy: Literal["on_worker_incremental", "builder_distribute"]
    repo_id: str
    tree_hash: str
    stream_key: str
    build_profile: str
    compile_cmd: list[str]            # executed in workspace dir ([] = no build)
    env: dict[str, str] = {}
    preserve_paths: list[str] = []    # e.g., ["build", "cmake-cache"] or ["target"]
    artifact_globs: list[str] = []    # files to tar up if strategy == builder_distribute
    build_cores: int = 4              # reservation the builder needs (declared by adapter)
    build_mem_mb: int = 2048

class RunPlan(BaseModel):
    argv: list[str]                   # supports placeholders: {WORKSPACE}, {SLOT_DIR}
    cwd: str                          # "{SLOT_DIR}" or "{WORKSPACE}"
    env: dict[str, str] = {}
    files_to_write: dict[str, str] = {}  # relative path in SLOT_DIR -> file content
    collect_globs: list[str] = ["*.json", "*.csv", "stdout.log", "stderr.log"]
    timeout_sec: int | None = None
    nice_level: int = 0               # e.g., 10 on desktop worker

class SimulatorAdapter(Protocol):
    name: str  # "mock" | "ns3" | "htsim" | "days"

    def fingerprint_rules(self) -> FingerprintSpec: ...
    def plan_resources(self, params: dict) -> GangResourceSpec: ...
    def make_build_plan(self, snapshot: SnapshotMeta, profile: str, jobs: int) -> BuildPlan: ...
    def materialize_slot(
        self,
        params: dict,
        seed: int,
        slot_ctx: SlotContext,  # rank, gang_size, cluster_manifest (list of rank->ip:ports)
    ) -> RunPlan: ...
    def parse_metrics(self, slot_result_dir: Path, exit_code: int) -> dict: ...
```

### Declarative project hooks (no NSaaS code changes for a new project)
`exp.yaml` may own the build/run pipeline of an arbitrary repository. Every key below is merged into each task's params,
participates in `run_hash`, and is rendered by the Control Plane into `BuildPlan`/`RunPlan`:

```yaml
build:
  subdir: extern/network_backend/ns-3     # simulator lives in a subdirectory
  pre_build_cmd: |                        # shell at the workspace root (codegen, shims)
  configure_if: cmake-cache/build.ninja   # configure only when this path is absent
  configure_cmd: [cmake, -S, ., -B, cmake-cache, -Dprotobuf_DIR={WORKSPACE}/.nsaas/shim]
  build_cmd: [cmake, --build, cmake-cache, -j, "{JOBS}"]
  preserve_paths: [extern/network_backend/ns-3/cmake-cache, extern/network_backend/ns-3/build]
run:
  cmd: ["{WORKSPACE}/bin/sim", "--algo={param_algo}", "--seed={SEED}"]
  cwd: "{SLOT_DIR}"
  setup_cmd: |                            # shell in {SLOT_DIR} before argv
  teardown_cmd: |                         # shell in {SLOT_DIR} after argv (e.g. report -> metrics.json)
  env: {CCL_DEBUG: "1"}
  timeout_sec: 5400
metrics_extract:
  files: ["result.json", "*.csv"]
  stdout: {throughput_mbps: "Throughput:\\s*([0-9.]+)"}
```

Placeholders: adapters resolve `{SEED}` and `{param_*}` (unknown `{param_*}` is a hard error); the worker resolves
`{WORKSPACE}`, `{SLOT_DIR}`, `{ARTIFACT_DIR}` and `{JOBS}`. `preserve_paths` are **relative to the workspace root**, so
they must include the `subdir` prefix when the build tree lives in a subdirectory.

### Simulator-Specific Notes
- **`mock`** (Milestone 1): Runs a simple shell/binary test command, supports configurable sleep, memory allocation, exit codes, and `gang_size > 1` TCP echo/barrier verification to test Gang scheduling without compiling heavy C++/Rust code. Its `BuildPlan.compile_cmd` is **empty**, which tells the worker to skip the build phase entirely.
- **`cmake`** (Milestone 2): Generic multi-translation-unit CMake C++ project (`cmake -S . -B build -G Ninja` + `cmake --build build -j N`, `preserve_paths=["build"]`). Used by the M2 acceptance fixture and available for hand-written simulators.
- **`ns3`** (Milestone 2): `on_worker_incremental`, preserves `build/` and `cmake-cache/`. Build runs `./ns3 configure` **only when `build/` is absent**, then `./ns3 build -j N` (falls back to `python3 ./ns3` when the wrapper is not executable). `materialize_slot` runs the compiled binary from `{WORKSPACE}/<binary>` (default `build/<target>`) with `cwd={SLOT_DIR}`, turning `attributes` into `--Key=value` flags. A `build_profile: cmake` escape hatch drives the same tree through plain CMake when the ns-3 wrapper is missing.
- **`htsim`** (Milestone 2): `on_worker_incremental` over Makefiles (`make -jN <subdir>`), selects the sub-binary (`htsim_roce`, `htsim_ndp`, ...) located at `{WORKSPACE}/<subdir>/<build_dir>/<binary>`, renders `.topo` / `.cm` configuration into `files_to_write`, and passes `-topo/-cm/-seed` flags in `{SLOT_DIR}`.
- **`days`** (Milestone 3): `builder_distribute` by default (Rust `cargo build --release`, `preserve_paths=["target"]`,
  artifact `target/release/*`), switchable per experiment with `strategy: on_worker_incremental`.
  - Single-node multi-threaded: `gang_size=1`, `cores_per_slot=params.threads` (the whole thread budget is reserved).
  - Cross-node: `gang_size=params.nodes` on `rack-lan` with `ports_needed=1`. `materialize_slot` renders the
    `ClusterManifest` three ways: env `NSAAS_RANK` / `NSAAS_WORLD_SIZE` / `NSAAS_LISTEN_ADDR` /
    `NSAAS_CONNECT_ADDR` / `NSAAS_PEERS_JSON`, files `{SLOT_DIR}/cluster_manifest.json` + `nsaas_peers.json`, and an
    optional `config_toml` template (`{RANK}`, `{WORLD_SIZE}`, `{LISTEN_ADDR}`, `{PEERS_JSON}`, `{MANIFEST_PATH}`).
  - Only nodes with a Rust toolchain advertise `days` (node-a / node-b here; `node-c` does not).

---

## 5. Scheduling & Gang Protocol

Scheduling is **Control-Plane driven** (centralized matching + worker command polling/WebSocket) so multi-node Gang jobs never deadlock.

### 5.1 Worker Registration & Heartbeat
- Every 5 seconds, Worker sends `POST /api/v1/workers/heartbeat` containing live `cpu_free`, `mem_free_mb`, `disk_free_gb`, active `slot_ids`, and `status` (`ONLINE` / `PAUSED`).
- Control Plane marks a worker `OFFLINE` if no heartbeat is received for **20 seconds** (`HEARTBEAT_TIMEOUT`).
- **Startup grace**: a freshly started Control Plane ignores stale heartbeats for one full `HEARTBEAT_TIMEOUT`, so a
  restart cannot mistake its own downtime for a cluster-wide outage and requeue every running experiment.
- **Shutdown**: the control unit runs uvicorn with `--timeout-graceful-shutdown 5`; worker long-polls cannot keep the
  old process (and its scheduler tick) alive past the reconnect window. The unit is written by `nsaas cluster deploy`
  so every seat converges on it.

### 5.2 Atomic Lease Reservation (for both `gang_size = 1` and `gang_size > 1`)
1. Scheduler picks highest-priority `PENDING` `TaskGroup`.
2. Filters `ONLINE` workers matching: `os`, `sim_type in simulators`, `tier == stable` (if `gang_size > 1`), `required_fabric in fabrics`, `disk_free_gb >= disk_floor_gb`, and available capacity (`(cpu_free - cpu_reserved) >= cores_per_slot` and `(mem_free_mb - mem_reserved_mb) >= mem_mb_per_slot * 1.15`).
   - Among eligible workers, prefer the one with the **fewest active slots**, breaking ties by the largest remaining headroom fraction (CPU, then memory). This keeps a small-but-idle node in the rotation instead of letting every task pile onto the biggest host.
3. Transitions `TaskGroup` to `LEASING` and issues `RESERVE_LEASE` commands (with TTL = 30s and `ports_needed`) to the $K$ selected workers.
4. Each worker locks local CPU/mem budget, binds/probes $P$ free TCP ports on its `required_fabric` IP (or loopback if $K=1$), and responds `LEASE_ACK(lease_id, ports)`.
5. **All-or-Nothing Commit**:
   - If all $K$ workers `ACK` within timeout: Control Plane builds `ClusterManifest` (`[{rank, node_id, ip, ports}, ...]`), calls `adapter.materialize_slot()` for each rank, and sends `START_SLOT(lease_id, build_plan, run_plan)` to all $K$ workers.
   - The `LEASING -> RUNNING` transition is a **compare-and-set** on `task_groups.status`; the first writer (ack handler
     or scheduler tick) wins and only it enqueues `START_SLOT`. Without this, concurrent rank acks start every rank twice
     and the duplicate rank-0 fails `bind` on the already-allocated port.
   - If any worker rejects or times out: Control Plane sends `RELEASE_LEASE` to all reserved workers and reverts `TaskGroup` to `PENDING`.

**Gang size generality.** The protocol above is written for arbitrary $K \ge 2$: selection produces a $K$-element node list, the commit is all-or-nothing across exactly those $K$ workers, and `ClusterManifest` carries $K$ rank entries. The *current physical cluster* can only satisfy **$K = 2$** (only `node-a` + `node-b` share `rack-lan`); the scheduler and manifest code MUST NOT hardcode 2. Milestone 1 exercises the $K = 1$ path end-to-end and ships the $K \ge 2$ selection/commit logic behind the same interface.

### 5.2.1 Gang Scheduling Details (`K >= 2`)
- **Two-phase scheduling.** Every tick schedules `gang_size > 1` groups first, then `gang_size == 1`, so a stream of
  single-node work can never starve a gang.
- **Hard filters** (all mandatory): `status == ONLINE`, `os == required_os`, `sim_type in simulators`,
  `disk_free_gb >= disk_floor_gb`, `tier == "stable"`, `required_fabric in fabrics`, K **distinct** `node_id`s, and —
  for `builder_distribute` — all K nodes share one `env_sig` so one artifact is valid for every rank.
- **Anti-starvation fabric hold.** If a gang cannot gather K nodes *because single-node work is occupying them* while
  the fabric is physically large enough (`ignore_capacity` pass), that fabric is held for the remainder of the tick and
  new single-node slots are steered to nodes outside it (e.g. `node-c`). The gang starts as soon as the
  rack nodes drain.
- **Zero-race port probes.** The worker resolves `required_fabric` to its own fabric IP, probes `ports_needed` ports
  and registers them in an in-memory `reservedPorts` map (owner = lease id). Each probe listener is closed
  immediately — keeping it open would let a peer complete a handshake against the probe socket and receive a RST when
  it closes. Ports stay reserved until the slot finishes.
- **Claim-once start.** `_start_group` performs `UPDATE task_groups SET status='RUNNING' WHERE group_id=? AND
  status='LEASING'`; only a `rowcount == 1` winner enqueues `START_SLOT`, which makes duplicate acks/tick passes no-ops.
- **All-or-nothing commit.** K `LEASE_ACK`s inside the TTL → build the `ClusterManifest` ordered by rank
  `0..K-1` (`{rank, node_id, ip, ports}`), call `adapter.materialize_slot` per rank, set `RUNNING`, broadcast
  `START_SLOT`. Any rejection/timeout → `RELEASE_LEASE` to every reserved worker, reservations rolled back, group
  back to `PENDING` with `retry_count += 1`.

### 5.3 Linked Fate & Fault Recovery
- If any `TaskSlot` in a `TaskGroup` exits non-zero, or its hosting worker goes `OFFLINE`:
  - Control Plane immediately sends `ABORT_SLOT` to all remaining slots in that `TaskGroup` (workers `SIGKILL` `-pgid`).
  - If `retry_count < max_retries` (for worker failure / preemption / ephemeral disconnect), `TaskGroup` increments `retry_count` and returns to `PENDING`.
  - Application-level non-zero exit codes (e.g., simulator assertion failure) mark `TaskGroup` as `FAILED` immediately without blind retrying unless configured.

---

## 6. Wire API Summary (`/api/v1`)

### Worker Control Plane Endpoints
- `POST /api/v1/workers/register` — Register node metadata, roles, tier, fabrics, and hardware.
- `POST /api/v1/workers/heartbeat` — Report live resources and receive pending commands (`RESERVE_LEASE`, `RELEASE_LEASE`, `START_SLOT`, `ABORT_SLOT`, `RUN_BUILD`) — or long-poll / WebSocket `/api/v1/workers/{node_id}/stream`.
- `POST /api/v1/workers/{node_id}/leases/{lease_id}/ack` — Confirm reservation & allocated ports.
- `POST /api/v1/workers/{node_id}/slots/{slot_id}/event` — State updates (`BUILDING`, `RUNNING`, `SUCCEEDED`, `FAILED`, `ABORTED`) plus live resources on `RUNNING`.
- `POST /api/v1/workers/{node_id}/builds/{build_hash}/event` — `BUILD_SUCCEEDED` (`object_path`, `log_path`) / `BUILD_FAILED` (`message`, `log_path`) for `builder_distribute`.
- `GET  /api/v1/objects/{path}` / `PUT /api/v1/objects/{path}` — Streamed `.tar.zst` upload/download (snapshots, artifacts, slot results).

### Client & Cluster Management Endpoints
- `GET  /api/v1/cluster/version` — Returns `{deployed_commit, deployed_at, api_version}` for safe Git fast-forward deploy checks.
- `GET  /api/v1/cluster/nodes` — List all nodes, tiers, fabrics, live utilization (`nsaas nodes`).
- `GET  /api/v1/cluster/worker-binaries` — Which `(os, arch)` worker binaries are already published; lets a deploy
  skip the Go build when `worker/` is unchanged.
- `GET  /api/v1/experiments?limit=N` — Recent experiments with `origin_host`, `stream_key`, `status` and group
  progress counts; `nsaas ls` filters this client-side (`--mine/--host/--sim/--status`).
- `POST /api/v1/snapshots/check` — `{tree_hash}` → `{exists, object_path, snapshot}` dedup probe.
- `POST /api/v1/snapshots` — streamed `snapshots/<tree_hash>.tar.zst` upload with provenance query params
  (`repo_id`, `sim_type`, `stream_key`, `origin_host`, `origin_path`, `git_branch`, `git_commit`); idempotent.
- `POST /api/v1/snapshots/{tree_hash}/patch` — optional `git diff HEAD` blob stored as `snapshots/<tree_hash>.dirty.patch`.
- `POST /api/v1/experiments` — Submit parsed `exp.yaml` (body: `spec_yaml`, optional `tree_hash`, `stream_key`,
  `build_profile`, `no_cache`), expand the parameter matrix, apply the `run_hash` cache, enqueue `TaskGroup`s.
  Cache hit → group created as `CACHED` with `cached_from_id` pointing at the successful ancestor; `nsaas pull`
  resolves that chain so cached experiments still export metrics and archives.
- `GET  /api/v1/experiments/{exp_id}` — Detailed status, progress counts, aggregated metrics.
- `POST /api/v1/experiments/{exp_id}/cancel` — Cancel pending & abort running groups.
- `GET  /api/v1/slots/{slot_id}/logs` — Fetch or tail stdout/stderr logs.
- `GET  /api/v1/experiments/{exp_id}/download` — Download aggregated metrics (CSV/Parquet/JSON) and/or raw slot archives.

---

## 7. Multi-Machine Development & Safe Deployment

- **Cluster Enrollment**:
  - `nsaas join --control http://node-a:8080 --token <tok> --role dev` (writes `~/.nsaas/config.yaml`).
  - `nsaas join --control ... --role dev,worker --tier stable --fabric rack-lan=198.51.100.11 --reserve-cpu 2 --reserve-mem 4G` (installs user-level `systemd` or `launchd` service).
- **Ephemeral Control**:
  - `nsaas worker pause` / `nsaas worker resume` (local worker drains active tasks and stops accepting new leases).
- **Shared source of truth**: the internal bare repo on `node-a` (`~/repos/nsaas.git`) is `origin` for every seat;
  GitHub remains a secondary remote. Each seat pushes/pulls like a normal Git checkout and deploys from its own HEAD.
- **Safe Framework Deployment (`nsaas cluster deploy`)**:
  1. Queries `GET /api/v1/cluster/version` on Control Plane.
  2. Runs `git merge-base --is-ancestor <deployed_commit> HEAD` locally. Aborts if local repo is behind (including a
     deployed commit that is not fetched yet) or diverged (prevents multi-account accidental rollback).
  3. `rsync` sources to the control host, reset its checkout to the deployed commit, `uv sync`, rewrite the
     `nsaas-control.service` unit and restart; wait for `/healthz`.
  4. Diffs `<deployed_commit>..HEAD -- worker/`. If it changed (or `--rebuild-worker`), cross-compile every registered
     `(os, arch)` target, upload the binaries and roll the workers. Otherwise reuse the published binaries and leave
     the workers untouched — a Go-less seat can still ship `control_plane/` / `adapters/` / `cli/` changes.
  5. Verify every node re-registers (one heartbeat) before reporting success.

---

## 7.1 Operations: enrollment, deployment, GC, live logs, dashboard

### Enrollment (`nsaas join`)
- Probes `os` / `arch` / `libc_sig`, writes `~/.nsaas/config.yaml` (CLI) and
  `~/.config/nsaas/worker.yaml` (worker; the legacy `~/.local/nsaas/worker.yaml` is still read by `nsaas doctor`),
  then installs a **user** service:
  `systemd --user` on Linux, `launchd` (`~/Library/LaunchAgents/com.nsaas.worker.plist`)
  on macOS. `nsaas worker uninstall` removes it.
- The worker binary is downloaded from the control plane
  (`GET /api/v1/cluster/worker-binary?os&arch`, backed by `binaries/nsaas-worker-<os>-<arch>`
  in the object store), so a new machine needs neither Go nor this repo.

### Deployment (`nsaas cluster deploy`)
1. Guard: `GET /api/v1/cluster/version` → `git merge-base --is-ancestor <deployed> HEAD`
   must succeed; dirty worktrees are refused. `--force` / `--allow-dirty` bypass with warnings.
2. `rsync` sources to the control host (excluding `.git`), reset its checkout to the deployed
   commit, `uv sync`, rewrite `nsaas-control.service` (`--timeout-graceful-shutdown 5`),
   restart with the new `NSAAS_DEPLOYED_COMMIT`, wait for `/healthz`.
3. Decide the worker rebuild from `git diff <deployed>..HEAD -- worker/` plus
   `GET /api/v1/cluster/worker-binaries`: unchanged + both binaries published → skip steps 4–5 and
   only the control plane changes. `--rebuild-worker` forces, `--dry-run` prints the decision.
4. If rebuilding: cross-compile every registered `(os, arch)` (`CGO_ENABLED=0`) and upload the binaries.
5. Rolling workers: `PAUSE` → wait for the local control port to report no running slots
   (`--drain-timeout`) → push binary → restart service → wait for a fresh heartbeat with the
   expected `agent_version` → `RESUME`. macOS workers are left to `nsaas join`/launchd.

### Storage GC
- `POST /api/v1/cluster/gc` (`nsaas gc`, plus a 6-hour background sweep):
  `keep_days` retention **or** an `80 GiB` free-space watermark, oldest first.
- **Hard invariant**: snapshots referenced by a non-terminal experiment, artifacts pinned by
  an unfinished group, and any `BUILDING` artifact are never deleted (dry-run reports them as
  `protected`).
- Workers GC locally: successful slot directories are removed right after results upload,
  the newest `keep_failed_slots` failed directories are kept for debugging, and artifact
  caches are LRU-capped by `max_cached_artifacts`.

### Live logs
- The worker tails `stdout.log` / `stderr.log` and pushes `<=64 KiB` chunks every ~2 s to
  `POST /api/v1/workers/{node_id}/slots/{slot_id}/log_chunk`, with a final drain before the
  terminal event.
- The control plane appends to `<data_dir>/slot_logs/<slot_id>/<stream>.log`.
  `GET /api/v1/slots/{slot_id}/logs?offset=N` returns
  `{offset, next_offset, data, status}`; without `offset` it returns plain text (archived
  slots fall back to the object store). `nsaas logs -f` polls until the slot is terminal.

### Dashboard
- `GET /` serves a single self-contained `control_plane/web/index.html` (no npm/Node).
  The page stores the bearer token in `localStorage` and calls `/api/v1/*` directly:
  cluster tiles, node capacity cards, experiment table and a drawer with groups/slots,
  extracted metrics and live per-slot logs.

## 8. Milestone Roadmap

- **Phase 0 (Cluster Probe & Repo Bootstrap)**: Read-only SSH hardware/OS/glibc/toolchain/fabric probe across workspace host, `node-a`, `node-b`, `node-c`; initialize monorepo & `cluster.yaml`.
- **Milestone 1 (Core Skeleton + `mock` E2E)**: Control Plane FastAPI + SQLite WAL + Object Store + Go Worker + `nsaas` CLI + `mock` adapter. Prove multi-machine execution, memory-aware scheduling, `pause/resume`, and result collection across all real nodes.
- **Milestone 2 (Codebase → Build → Run Pipeline)**: Source snapshot hashing, `stream_key` LRU incremental build workspaces with `flock`, `run_hash` cache dedup, `ns3` and `htsim` adapters.
- **Milestone 3 (Gang Scheduling & `days`)**: Atomic multi-node lease reservation, dynamic port probing, `ClusterManifest`, `ABORT_GANG` linked-fate cleanup, `builder_distribute` strategy, and `days` adapter.
- **Milestone 4 (Polish & Observability)**: `nsaas cluster deploy` with Git fast-forward guard, `nsaas join` auto-service installer, lightweight Web Dashboard on `node-a`, Parquet/CSV metric aggregation.
- **Milestone 5A (Project isolation & onboarding)**: content-independent `repo_id`, declarative `build`/`run`/
  `metrics_extract` hooks, per-project fingerprint excludes, first real external project (example ns-3/CCL).
- **Milestone 5A.1 (Audit fixes)**: `build_fingerprint` in the worker marker and `build_hash`, generic snapshot
  excludes, non-destructive worker-config merge, `setup_cmd`/`teardown_cmd` timeouts and abort semantics.
- **Milestone 5B (Multi-seat collaboration)**: shared internal Git origin, `nsaas ls` / `nsaas doctor`, Go-less
  incremental deploy, atomic gang start, CP restart grace, three-seat heterogeneous mixed run.