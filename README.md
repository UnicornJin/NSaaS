# NSaaS — Network Simulator as a Service

Distributed **build-and-execute** platform for network simulators (`ns-3`, `htsim`, `days`,
plus a `mock` workload) across a heterogeneous Tailscale cluster.

- **Control Plane** (Python/FastAPI + SQLite WAL): experiments, gang scheduling, artifact
  single-flight builds, object store, GC, live log aggregation, read-only dashboard.
- **Worker** (Go, static, zero CGO): simulator-agnostic executor. It only ever receives
  declarative `BuildPlan` / `RunPlan` payloads, runs them in isolated process groups and
  ships logs, results and artifacts back.
- **CLI** (`nsaas`): submit / watch / logs / pull / gc / join / cluster deploy.

```
dev seat (laptop/desktop, ephemeral) ──overlay──┐
                                                │
control host (control + worker, stable) ────────┤   rack-lan: low-latency L2 between
worker node  (worker, stable) ──────────────────┘   the two fabric-attached nodes only
worker node  (worker, stable, overlay only)
```

---

## 1. Prerequisites

| Where | Needs |
| :--- | :--- |
| Any machine using the CLI | `uv` (Python 3.12 is provisioned by `uv`) |
| Control plane host | `uv`, password-less SSH from the dev machine |
| Building/deploying | `go` ≥ 1.22, `rsync`, `ssh` |
| Workers | nothing but the binary (downloaded by `nsaas join`); `cargo`/`cmake`/`ninja` only for the simulators you actually run |

```sh
cd ~/nsaas
uv sync                 # creates .venv with fastapi, typer, pyarrow, …
uv run nsaas --help
make verify             # pytest + ruff + go vet + go test -race
```

## 2. Join a machine (dev or worker)

```sh
# dev-only client
uv run nsaas join --control http://<control-host>:8080 --token "$NSAAS_TOKEN" --role dev

# compute node: probes os/arch/libc, writes ~/.local/nsaas/worker.yaml,
# downloads the matching worker binary from the control plane and installs
# systemd --user (Linux) or launchd (macOS)
uv run nsaas join --control http://<control-host>:8080 --token "$NSAAS_TOKEN" \
  --role dev,worker --tier ephemeral \
  --fabric tailscale=192.0.2.13 \
  --simulators mock --reserve-cpu 2 --reserve-mem 4096 \
  --disk-floor 10 --nice 10

uv run nsaas worker uninstall     # removes the unit/plist
```

Config lands in `~/.nsaas/config.yaml` (CLI) and `~/.config/nsaas/worker.yaml` (worker; the
legacy `~/.local/nsaas/worker.yaml` is still recognised). `--role dev` only writes the CLI
config, so a machine can be a worker *and* an independent dev seat without touching its
running worker service.

## 2.1 Multi-seat development

Every node can own a checkout and submit as a different `origin_host`. The internal bare
repository on the control host is the shared `origin`; GitHub stays as a secondary remote.

```sh
git clone dev@<control-host>:repos/nsaas.git ~/nsaas
cd ~/nsaas && uv tool install --editable .      # `nsaas` lands in ~/.local/bin
nsaas join --control http://<control>:8080 --token "$NSAAS_TOKEN" --role dev
nsaas doctor                                    # config / auth / git sync / disk / worker

nsaas ls --mine                                 # my experiments + progress
nsaas ls --host <worker-node> --status RUNNING        # what another seat is running
```

## 3. Run an experiment

```sh
# 1. describe it (matrix or explicit task list)
cat examples/mock_exp.yaml

# 2. submit: fingerprints the repo, uploads the snapshot once, expands the matrix
uv run nsaas submit examples/mock_exp.yaml

# 3. watch / inspect
uv run nsaas status <exp_id>
uv run nsaas watch  <exp_id>
uv run nsaas logs <slot_id> -f            # live tail until the slot finishes
uv run nsaas logs --build <build_hash>    # compile log of a builder_distribute artifact

# 4. download results (archives + metrics.csv + metrics.parquet)
uv run nsaas pull <exp_id> -o results/
```

Editing source and re-submitting with the same `--stream` reuses the worker's incremental
workspace (only changed translation units recompile); re-submitting an unchanged tree hits
the `run_hash` result cache unless you pass `--no-cache`.

```python
import pyarrow.parquet as pq
df = pq.read_table("results/<exp>/metrics.parquet").to_pandas()
df.groupby("param_tag")["metric_mbps"].describe()
```

## 3.1 Working on an external project (the normal case)

Projects live outside this repo. Install the CLI once, then work from the project checkout:

```sh
uv tool install --editable ~/nsaas     # `nsaas` on PATH for every directory

cd ~/projects/ns3-ccl
nsaas submit nsaas_ccl_exp.yaml        # repo: "." is resolved against cwd
nsaas logs <slot_id> -f
nsaas pull <exp_id> -o /tmp/ccl_results
```

The experiment file owns everything project-specific (see `examples/ccl_ns3_template.yaml`): the
ns-3 subdirectory, a protobuf CMake shim written by `build.pre_build_cmd`, per-slot
topology/output setup, and a `run.teardown_cmd` that turns the simulator report into
`metrics.json`:

```yaml
sim_type: ns3
repo: .
repo_id: ns3-ccl-microbench      # stable across machines; defaults to git-origin hash
build:
  subdir: extern/network_backend/ns-3
  pre_build_cmd: |                  # codegen / shims at the workspace root
  configure_if: cmake-cache/build.ninja
  configure_cmd: [cmake, -S, ., -B, cmake-cache, -DNS3_MPI=ON, -Dprotobuf_DIR={WORKSPACE}/.nsaas/shim]
  build_cmd: [cmake, --build, cmake-cache, -j, "{JOBS}"]
  preserve_paths: [extern/network_backend/ns-3/cmake-cache, extern/network_backend/ns-3/build]
run:
  cmd: ["{WORKSPACE}/extern/network_backend/ns-3/build/scratch/ns3.42-AstraSimNetwork-debug", ...]
  cwd: "{SLOT_DIR}/work/ns3/build/scratch"
  setup_cmd: |                      # per-slot isolation for cwd-relative outputs
  teardown_cmd: |                   # report -> metrics.json
metrics_extract:
  files: ["metrics.json"]
  stdout: {packet_payload_bytes: "Packet payload size:\\s*([0-9]+)"}
matrix:
  network: [placeholder, ecmp_baseline, solution]
  workload: [32mb, 64mb]
```

No NSaaS code change is needed for a new simulator/project: `{JOBS}` is memory-aware, and
`preserve_paths` keep the incremental build cache so re-submitting after a one-file edit rebuilds
only the affected targets.

## 4. Deploy framework changes

```sh
git commit -am "my change"
uv run nsaas cluster deploy            # guarded + rolling
```

The deploy refuses to run when the local `HEAD` is **behind or diverged** from the deployed
commit, or when the working tree is dirty (override with `--force` / `--allow-dirty`). If
`worker/` changed it cross-compiles `linux/amd64` + `darwin/arm64` workers, uploads them for
`nsaas join` and rolls every Linux worker (`PAUSE → drain → push → restart → verify → RESUME`).

When `worker/` is unchanged **and** both binaries are already published, the Go build and the
worker roll are skipped: only the control plane is synced and restarted. That makes
`control_plane/` / `adapters/` / `cli/` changes deployable from seats without a Go toolchain
(a Python-only seat is enough). `--rebuild-worker` forces the full path, `--dry-run` prints
the rebuild decision without touching the cluster.

## 5. Dashboard

Open `http://<control-host>:8080/` in a browser and paste the cluster bearer token (kept in
`localStorage`). It refreshes every 3 s and shows node capacity, experiment progress and a
per-slot live log view. The page is read-only and needs no build tooling.

## 6. Storage hygiene

```sh
uv run nsaas gc --dry-run                 # what would be reclaimed
uv run nsaas gc                           # retention window / watermark eviction
uv run nsaas gc --keep-days 7 --floor-gb 100
```

Snapshots and artifacts referenced by a live experiment (or a `BUILDING` artifact) are never
deleted. The control plane also sweeps every 6 h (`NSAAS_GC_INTERVAL_SEC`).

## 7. Repository layout

```
control_plane/   FastAPI app, SQLite WAL, scheduler, GC, log spool, web/index.html
adapters/        mock, cmake, ns3, htsim, days  (BuildPlan/RunPlan + metric parsing)
cli/             Typer CLI, join/deploy helpers
worker/          Go worker (executor, builder, artifact cache, log streaming, GC)
docs/            probe template, multi-seat guide (private reports stay untracked)
examples/        mock/cmake/ns3/htsim/days experiment specs and fixtures
scripts/         deploy wrapper, local-doc restore
.opencode/       repo-local agent skill (mirrored into .claude/ and .agents/)
Makefile         standard commands; `make verify` is the definition of done
tests/           pytest suite for the control plane + adapters
```

## 8. Troubleshooting

| Symptom | Check |
| :--- | :--- |
| nodes missing | `uv run nsaas nodes`; on the node `journalctl --user -u nsaas-worker -n 50` / `tail ~/.local/nsaas/logs/worker.err.log` |
| task stuck `PENDING` | `nsaas nodes` for capacity/`disk_floor`; gang jobs need `rack-lan` on `stable` nodes |
| `507` on upload | object store below the 50 GB floor — run `nsaas gc` |
| deploy refused | fetch/rebase onto the deployed commit, or `--force` if you really mean it |

## 9. Documentation map

This tree is meant to be driven by coding agents: [`AGENTS.md`](AGENTS.md) is the single entry
point, and a repo-local skill (`.opencode/skills/nsaas/SKILL.md`) carries the standard workflows.
`ARCHITECTURE.md` and `PROGRESS.md` are **local-only working docs**: deliberately untracked and
never published, restored on a fresh seat with `make docs`.

| File | Purpose |
| :--- | :--- |
| [`AGENTS.md`](AGENTS.md) | Entry point for coding agents: reading order, invariants, commands, change-impact map, handoff protocol. |
| `.opencode/skills/nsaas/SKILL.md` | Agent skill: submit/monitor/debug/onboard/deploy workflows and an `exp.yaml` reference. Mirrored into `.claude/skills/` and `.agents/skills/`. |
| `ARCHITECTURE.md` *(local-only)* | Domain model, SQLite schema, adapter contract, gang protocol, wire API, deploy/GC semantics. |
| `PROGRESS.md` *(local-only)* | Current phase, decision log, per-milestone results and next task; the commit body is the cross-machine handoff. |
| [`docs/cluster_probe.example.md`](docs/cluster_probe.example.md) | What to record when probing a deployment (machine-specific reports stay private). |
| [`docs/multi_seat.md`](docs/multi_seat.md) | Multi-seat quickstart: internal Git origin, `nsaas ls` / `nsaas doctor`, Go-less deploy. |
| [`examples/`](examples/) | Reference `exp.yaml` fixtures (`mock`, `cmake`, `htsim`, `days` gangs). |
