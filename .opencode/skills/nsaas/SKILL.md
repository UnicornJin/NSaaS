---
name: NSaaS
description: Standard workflows for the NSaaS repository and cluster. Use it whenever you work in this repo or drive the `nsaas` CLI: submit/monitor/cancel experiments, debug failed slots or builds, onboard a simulator project with exp.yaml, add a simulator adapter, change the control plane or Go worker, deploy safely, and verify before handoff.
---

# NSaaS operating skill

**Read `AGENTS.md` first** — it holds the invariants and the safety rules. This skill is the
procedure layer: exact commands, decision trees, and the mistakes that cost the most time.
All paths are relative to the repository root.

> A second reference ships beside this file: [`references/exp-schema.md`](references/exp-schema.md)
> is the field-by-field `exp.yaml` contract (top-level keys, per-adapter params, placeholders,
> metrics extraction). Read it before writing or changing an experiment spec.

---

## 0. Preflight (every session)

```sh
cd <repo-root>
test -f ARCHITECTURE.md || make docs     # local-only docs, restored from git history
uv sync                                  # idempotent
make verify                              # baseline: pytest + ruff + go vet + go test -race
```

Then, only if the task needs the cluster:

```sh
nsaas doctor        # config, token/auth, git-vs-deployed, disk, local worker service
nsaas nodes         # capacity, tier, fabric, disk_floor, status
```

If `make verify` is red before you change anything, stop and report it — do not "fix" unrelated
tests silently.

---

## 1. Pick the workflow

| The user wants… | Go to |
| :--- | :--- |
| run / re-run an experiment | §2 |
| understand why a run failed | §3 |
| put a new project or simulator on the cluster | §4 |
| add or change a `SimulatorAdapter` | §5 |
| change models, DB, API, scheduler or gangs | §6 |
| change the Go worker | §7 |
| ship a change to the cluster | §8 |
| prove a change works | §9 |

---

## 2. Submit, monitor, collect

Always start with the `mock` smoke test — it needs no source snapshot and proves the whole path:

```sh
uv run nsaas submit examples/mock_exp.yaml
uv run nsaas status <exp_id>
uv run nsaas logs <slot_id> --stream stderr
uv run nsaas pull <exp_id> -o results/
```

A real project is the same command with an `exp.yaml` in (or pointing at) the project checkout:

```sh
cd <project>
nsaas submit exp.yaml                 # repo/repo_id usually come from the YAML
nsaas watch  <exp_id>                 # polls until COMPLETED/FAILED/CANCELLED
nsaas logs   <slot_id> -f             # live tail; Ctrl-C stops watching, not the slot
nsaas pull   <exp_id> -o results/     # summary.json, metrics.csv, metrics.parquet, slots/
```

Useful flags: `--repo <path>` overrides the source tree, `--stream <key>` shares/isolates the
incremental build workspace (`<host>:<branch>` by default), `--name` overrides the experiment
name, `--no-cache` bypasses the `run_hash` result cache.

Before submitting something expensive:

```sh
nsaas ls --host <node> --status RUNNING   # other seats' work
nsaas nodes                               # free cores/mem, disk floor
```

**Do not** `nsaas cancel` another seat's experiment: it aborts running slots and kills their
process groups.

Sanity-check a spec without contacting the cluster:

```sh
uv run python - <<'PY'
from pathlib import Path
from control_plane.spec import parse_spec, expand_params
spec = parse_spec(Path("exp.yaml").read_text())
combos = expand_params(spec)
print(spec.name, spec.sim_type, "->", len(combos), "task(s)")
for c in combos[:3]:
    print(c)
PY
```

---

## 3. Debug a failed run (in this order)

1. `nsaas status <exp_id>` — read per-group status, `run_hash`, `build_hash`, and the
   `failed builds (compile logs)` hint.
2. Build failure → `nsaas logs --build <build_hash>` (repeat for each hash).
3. Slot failure → `nsaas logs <slot_id> --stream stderr --tail 400`, then `--stream stdout`.
4. Still unclear → `nsaas pull <exp_id>` and inspect `slots/<slot>/` (`stdout.log`,
   `stderr.log`, `metrics.json`, collected files).
5. `PENDING`/`LEASING` forever → `nsaas nodes`: free capacity, `disk_floor_gb`, `tier`,
   `fabric`; gangs need two `stable` nodes sharing the required fabric. The scheduler logs
   `fabric hold this tick` while it waits — that is expected, not a bug.
6. Repeated identical work → check `run_hash` caching: same `(sim, tree_hash, profile, params,
   seed)` is served from cache; use `--no-cache` when you intentionally want a re-run.
7. Node disappeared / heartbeat timeout → worker logs on that node:
   `journalctl --user -u nsaas-worker -n 50` or `tail ~/.local/nsaas/logs/worker.err.log`.

Never "fix" a failure by widening `preserve_paths` or deleting cache directories first; find the
first failing command in the build/slot log.

---

## 4. Onboard a new project (usually zero NSaaS code)

The normal path is an `exp.yaml` only — no adapter, no Go change. See
[`examples/ccl_ns3_template.yaml`](../../../examples/ccl_ns3_template.yaml) for a complete ns-3
case. Minimum shape:

```yaml
name: my-sweep
sim_type: ns3            # mock | cmake | ns3 | htsim | days
repo: .                  # resolved against exp.yaml / cwd
repo_id: my-project      # stable across machines; defaults to a git-origin hash
build_profile: optimized
build:
  subdir: extern/ns-3
  configure_cmd: [./ns3, configure, --build-profile=optimized]
  build_cmd: [./ns3, build, -j, "{JOBS}"]
  preserve_paths: [build, cmake-cache]
run:
  cmd: ["{WORKSPACE}/build/scratch/my-sim", "--case={param_case}"]
  cwd: "{SLOT_DIR}"
  teardown_cmd: |          # turn the simulator report into metrics.json
    python3 tools/report.py > metrics.json
metrics_extract:
  files: ["metrics.json"]
  stdout: {throughput_mbps: "Throughput:\\s*([0-9.]+)"}
matrix:
  case: [a, b, c]
```

Rules that prevent most onboarding errors:

- **`repo_id` is identity, not a directory name.** Keep it stable across machines and branches;
  changing it silently forks the workspace/artifact cache.
- **Use placeholders, never relative assumptions**: `{WORKSPACE}`, `{SLOT_DIR}`,
  `{ARTIFACT_DIR}`, `{JOBS}`, `{SEED}`, `{param_<key>}`. The worker substitutes the path ones.
- **Generated build state must be excluded from the fingerprint and/or preserved**:
  `build/**`, `cmake-cache/**`, `*.o`, `target/**` are excluded by default per adapter; add
  `fingerprint.exclude` for project-specific outputs.
- **Metrics only come from what you collect.** Everything is read from `{SLOT_DIR}` (the run
  `cwd`); declare `metrics_extract` or write `metrics.json`/`metrics.csv` there.
- **`teardown_cmd` must be idempotent and quiet**; it runs after the simulator exits (timeout
  → abort semantics). `setup_cmd` runs before it.
- **Validate before submitting** with the snippet in §2, then `make test` (adapter/spec tests).

If the project is a *new simulator kind* (not mock/cmake/ns3/htsim/days), go to §5.

---

## 5. Add or change a simulator adapter (Python only)

Contract: `adapters/base.py::SimulatorAdapter` — `name`, `fingerprint_rules`, `plan_resources`,
`make_build_plan`, `materialize_slot`, `parse_metrics`.

Checklist:

1. Implement the protocol in `adapters/<name>.py`; keep it **pure** (no network, no DB, no
   host-specific paths). Raise `AdapterError` for bad params.
2. Register it in `adapters/registry.py` (and update its docstring).
3. Return a declarative `BuildPlan` / `RunPlan`; never execute anything.
4. Add unit tests in `tests/test_adapters.py`: resource planning, argv/env/files rendering,
   placeholder resolution, `AdapterError` cases, metric parsing.
5. Add an `examples/*.yaml` and mention it in `references/exp-schema.md`.
6. Run `make test lint`.

Hard rules:

- The Go worker must stay simulator-agnostic. If you need a new capability, add it to the plan
  schema (`control_plane/models.py` + `worker/api.go`), not a simulator-specific branch.
- `BuildPlan` fields are the *declaration* of resources (`strategy`, `preserve_paths`,
  `build_cores`, `build_mem_mb`, `artifact_globs`), not scheduler constants.
- Binaries passed by users are bare names (`target`, `binary`) unless a full template (`run.cmd`)
  is used; reject absolute/`..` paths like the existing adapters do.
- `builder_distribute` (e.g. `days`) publishes one artifact per
  `(tree_hash, sim, profile, env_sig, build_fingerprint)`; run argv then uses `{ARTIFACT_DIR}`.

---

## 6. Change models / DB / API / scheduler

This is contract territory; `ARCHITECTURE.md` §3, §5, §6 is authoritative (run `make docs` if the
file is missing).

1. Change `control_plane/models.py` (Pydantic v2) and mirror the struct in `worker/api.go`.
2. If the SQLite schema changes: `control_plane/db.py` (WAL, migrations are additive) and
   `ARCHITECTURE.md` §3.
3. If a route changes: `control_plane/api/*` + `cli/client.py` + `ARCHITECTURE.md` §6; keep
   `/api/v1/...` versioning.
4. Scheduling/lease/gang changes: preserve the guarantees (claim-once command queue, lease TTL,
   `LEASING → RUNNING` compare-and-set, linked-fate abort, fabric hold) and extend
   `tests/test_scheduler.py` / `tests/test_gang.py`.
5. Run `make verify` (includes the Go contract tests) and consider `make e2e` on a joined seat.

---

## 7. Change the Go worker

Rules (`AGENTS.md` §2): zero CGO, process-group isolation via `Setpgid`, whole-group kill,
`flock` via `golang.org/x/sys/unix.Flock`, stream-keyed workspaces, no simulator knowledge.

```sh
cd worker
gofmt -l .                 # must print nothing
go vet ./...
go test -race ./...
CGO_ENABLED=0 go build -o nsaas-worker .
cd .. && make verify
```

- Cross-compile targets must stay: `GOOS=linux GOARCH=amd64` and `GOOS=darwin GOARCH=arm64`.
- If you touch `procattr_*.go`, `lock.go`, exec/build/GC, add a test that proves the invariant
  (process group killed, lock held, workspace evicted), not just the happy path.
- Deploy only after `worker/` builds for both targets; `nsaas cluster deploy` rolls Linux workers
  when `worker/` changed.

---

## 8. Deploy

```sh
git status --porcelain          # must be empty (or use --allow-dirty deliberately)
make verify
nsaas doctor                    # git relation: same/ahead, never behind/diverged
nsaas cluster deploy --dry-run  # prints the rebuild/roll decision
nsaas cluster deploy
```

- The guard refuses a checkout that is **behind or diverged** from the deployed commit, or dirty.
  `--force` / `--allow-dirty` are human decisions; do not use them on your own.
- `worker/` unchanged + both worker binaries published → Python-only deploy (no Go toolchain
  needed). `--rebuild-worker` forces the full cross-compile + worker roll.
- Rollout is `PAUSE → drain → push → restart → verify → RESUME`; a failed verify leaves the
  worker paused — check `nsaas nodes` and the unit logs, then `nsaas worker resume`.
- `--reset-worker-config` overwrites worker policy keys; the default merges **set-if-missing**.

---

## 9. Verification recipes

| Goal | Command |
| :--- | :--- |
| Python only | `make test lint` |
| Worker changed | `make worker-test` (then `make verify`) |
| Everything | `make verify` |
| Cluster smoke | `nsaas submit examples/mock_exp.yaml` → `status` → `pull` |
| K=2 gang | `nsaas submit examples/gang_exp.yaml --repo examples/gang_proj --stream <unique>` |
| Incremental build | submit `examples/cmake_exp.yaml` twice; second run must be `cached`/fast |
| Spec still valid | `uv run pytest tests/test_spec.py tests/test_adapters.py` |
| Publishable tree | `uv run pytest tests/test_public_hygiene.py` |
| Agent docs intact | `uv run pytest tests/test_agent_docs.py` |

`make e2e` is the short alias for the mock smoke test. Gang tests require two `tier=stable`
nodes on the same fabric; do not run them while another seat is using those nodes.

---

## 10. Pitfalls (each one has bitten before)

| Mistake | Correct behaviour |
| :--- | :--- |
| Adding an `ns-3` branch in `worker/` | Render it in `adapters/ns3.py` into `RunPlan` |
| Using `cwd`-relative paths in `run.cmd` | Use `{WORKSPACE}` / `{SLOT_DIR}` / `{ARTIFACT_DIR}` |
| Reusing a `stream_key` across branches | Default `<host>:<branch>`; pass `--stream` intentionally |
| Assuming the result cache is stale | Same `(sim, tree_hash, profile, params, seed)` → cached; `--no-cache` |
| Metrics missing after a run | Write `metrics.json` in `{SLOT_DIR}` or declare `metrics_extract.files` |
| Gang stuck `PENDING` | Needs `tier=stable` × required `fabric`; check `nsaas nodes` |
| `507` from the control plane | Object store under the 50 GB floor → `nsaas gc` |
| Editing `ARCHITECTURE.md` and expecting it on GitHub | It is local-only; commit the change in code/tests instead |
| Force-pushing to "fix" diverged seats | Rebase onto the deployed commit; `--force` is human-only |

---

## 11. Handoff

Follow `AGENTS.md` §5 and §7: `make verify`, update the local `PROGRESS.md`, and commit with
`what changed / verification run / next step` in the body (that body is the cross-machine
handoff, since `PROGRESS.md` is not tracked).
