# `exp.yaml` reference (NSaaS experiment spec)

Authoritative parser: `control_plane/spec.py`. Adapters consume the merged task params; the Go
worker never sees YAML. This file is a quick contract — if it disagrees with the code, the code
wins, so fix this file in the same change.

---

## 1. Top-level keys

| Key | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `name` | str | `unnamed-experiment` | display name |
| `sim_type` | str | `mock` | one of `mock`, `cmake`, `ns3`, `htsim`, `days` |
| `stream_key` | str | `local:main` / CLI overrides | incremental build workspace identity |
| `build_profile` | str | `default` | build variant (e.g. `Release`, `optimized`, `release`) |
| `seed` | int | `0` | experiment seed; also part of `run_hash` |
| `repo` | str | `None` | source tree, resolved against the YAML location / cwd |
| `repo_id` | str | git-origin hash | **stable** content-independent identity |
| `defaults` | map | `{}` | params merged into every task |
| `matrix` | map[str, list] | `{}` | cartesian product → tasks |
| `tasks` | list[map] | `[]` | explicit tasks (mutually exclusive with `matrix`) |
| `build` | map | `{}` | project build hooks (see §2) |
| `run` | map | `{}` | project run hooks (see §3) |
| `metrics_extract` | map | `{}` | output parsing rules (see §4) |
| `fingerprint` | map | `{}` | `exclude: [glob, ...]` for the snapshot |

Rules:

- `matrix` and `tasks` are **mutually exclusive**; `matrix` values must be non-empty lists.
- `mock` ignores `repo`/`fingerprinting`: `tree_hash` stays all-zero and nothing is uploaded.
- `tree_hash` is computed, never authored.
- Every expanded task is a `TaskGroup`; `gang_size`/`nodes` then splits it into slots.

---

## 2. `build:` hooks

Merged into every task as top-level params. The control plane rewrites the adapter's
`BuildPlan.compile_cmd` when any are present (see `service._apply_build_overrides`).

| Key | Type | Meaning |
| :--- | :--- | :--- |
| `subdir` | str | `cd` into this directory before configure/build |
| `pre_build_cmd` | str | shell snippet run **before** `cd subdir` (codegen, CMake shims) |
| `configure_cmd` | list[str] | configure step, e.g. `[cmake, -S, ., -B, cmake-cache]` |
| `configure_if` | str | run configure only when this path is **absent** (default: `build`) |
| `build_cmd` | list[str] | build step, e.g. `[cmake, --build, cmake-cache, -j, "{JOBS}"]` |
| `preserve_paths` | list[str] | build state kept across submissions (workspace + artifact) |
| `build_cores` | int | builder CPU budget declaration |
| `build_mem_mb` | int | builder memory budget declaration |

If `configure_cmd` is set without `build_cmd`, the adapter's default build body is appended.
`fingerprint.exclude` globs are implicitly preserved on the worker so a sync does not delete
locally generated inputs.

## 3. `run:` hooks

Mapped to `run_*` params (`cmd` → `run_cmd`).

| Key | Type | Meaning |
| :--- | :--- | :--- |
| `cmd` | list[str] | full argv template (overrides adapter argv rendering; ns3 supports `{SEED}` / `{param_<key>}`) |
| `cwd` | str | working directory (default `{SLOT_DIR}`) |
| `env` | map[str, str] | extra environment |
| `timeout_sec` | int | wall-clock timeout for the simulator |
| `setup_cmd` | str | shell snippet before the run |
| `teardown_cmd` | str | shell snippet after the run (report → `metrics.json`) |
| `setup_timeout_sec` | int | default 300 |
| `teardown_timeout_sec` | int | default 120 |

`setup_cmd` / `teardown_cmd` failure (or timeout) aborts the slot.

## 4. `metrics_extract:`

Applied by `adapters/metrics.py` on top of the base parse (`metrics.json`/`results.json`,
`metrics.csv`/`results.csv`, then `key=value` on stdout).

```yaml
metrics_extract:
  files: ["metrics.json", "out/*.csv"]   # relative to {SLOT_DIR}; .json/.csv/.tsv
  stdout_file: stdout.log                # default
  stdout:
    throughput_mbps: "Throughput:\\s*([0-9.]+)"
```

Base metrics always include `exit_code` and `ok`. Only files matched by the adapter's
`collect_globs` and the run `cwd` are visible.

---

## 5. Placeholders

| Placeholder | Substituted by | Meaning |
| :--- | :--- | :--- |
| `{JOBS}` | worker | effective compile parallelism (memory-aware) |
| `{WORKSPACE}` | worker | synced source tree |
| `{SLOT_DIR}` | worker | private per-slot directory (run cwd, results) |
| `{ARTIFACT_DIR}` | worker | unpacked `builder_distribute` artifact |
| `{SEED}` | adapter (ns3 `run.cmd`) | experiment seed |
| `{param_<key>}` | adapter (ns3 `run.cmd`) | task parameter, e.g. `--case={param_case}` |
| `{RANK}`, `{WORLD_SIZE}`, `{LISTEN_ADDR}`, `{PEERS_JSON}`, `{MANIFEST_PATH}` | days `config_toml` | gang template values |

Never use relative paths for build/run binaries; the worker's cwd is not your checkout.

---

## 6. Per-adapter parameters

Common to most adapters: `cores` (slot CPUs), `mem_mb` (slot memory), `fabric` (required fabric
for `K>1`), `os` (`linux`/`darwin`), `timeout_sec`, `nice_level`.

### `mock`

| Param | Meaning |
| :--- | :--- |
| `tag` | label echoed into metrics |
| `sleep_sec` | work duration |
| `fail` | exit non-zero on purpose |
| `mem_mb` | allocate and hold this much memory |
| `log_every_sec` | emit a tick log line every N seconds (live log tests) |
| `gang_size` | requested gang width |
| `cores`, `fabric`, `os` | as common |

### `cmake`

| Param | Meaning |
| :--- | :--- |
| `target` (or `binary`) | bare executable name under `build/` (required) |
| `build_dir` | default `build` |
| `run_args` | argv tail |

### `ns3`

| Param | Meaning |
| :--- | :--- |
| `target` | ns-3 target, e.g. `scratch/my-sim` (binary becomes `build/<target>`) |
| `binary` | explicit relative binary path (alternative to `target`) |
| `subdir` | ns-3 checkout subdirectory inside the repo |
| `run_args` | argv tail |
| `attributes` | `{name: value}` → `--name=value` (unless `param_flags: false`) |
| `seed_flag` | append `--RngRun=<seed>` (default false) |
| `config` | JSON payload written to `ns3_config.json` |
| `run_env` | extra env map |
| `run_cmd`/`run_cwd`/`run_setup_cmd`/`run_teardown_cmd` | from `run:` hooks |
| `run_timeout_sec` | overrides `timeout_sec` for the run |

Build defaults (`./ns3 configure` + `./ns3 build`) are used unless `build:` hooks override them.
`build_profile: cmake` selects the direct CMake escape hatch.

### `htsim`

| Param | Meaning |
| :--- | :--- |
| `binary` | bare name: `htsim_roce`, `htsim_ndp`, `htsim_tcp`, `htsim` |
| `subdir` | repo-relative build directory |
| `build_dir` | default `build` |
| `topo` / `topo_lines` | `.topo` file content (string or list of lines) |
| `cm` / `cm_lines` | `.cm` file content |
| `topo_flag` / `cm_flag` | default `-topo` / `-cm` |
| `args` | argv tail |
| `seed_flag` / `seed_flag_name` | default `true`, `-seed` |

### `days`

| Param | Meaning |
| :--- | :--- |
| `nodes` | gang width (`1` = single node multi-thread) |
| `threads` | threads per rank when `nodes == 1` |
| `binary` | bare Cargo binary name (default `days`) |
| `args` | argv tail |
| `strategy` | `builder_distribute` (default) or `on_worker_incremental` |
| `config_toml` | optional TOML template; `config_toml_name` sets the file name |
| `fabric` | required for `nodes > 1` (default `rack-lan`) |

Injected for gangs: env `NSAAS_RANK`, `NSAAS_WORLD_SIZE`, `NSAAS_LISTEN_ADDR`,
`NSAAS_PEERS_JSON`, `NSAAS_MANIFEST`, `NSAAS_CONNECT_ADDR` (rank > 0); files
`cluster_manifest.json`, `nsaas_peers.json`.

---

## 7. Caching and identity

- `tree_hash` = filtered snapshot content hash (`fingerprint.exclude` applied, mtimes preserved).
- `run_hash` = `sha256(sim_type | tree_hash | build_profile | canonical(params) | seed)`.
  Identical work is served from the result cache unless `--no-cache`.
- `build_hash` is keyed by the tree and the build fingerprint
  (`sha256(compile_cmd, env, preserve_paths, build_cores)`), so changing only `build.*` rebuilds.
- `repo_id` must be stable across machines and branches; the default derives from the git origin
  (or a host:path hash). Changing it forks the workspace/artifact cache.

---

## 8. Worked examples

Minimal mock smoke:

```yaml
name: mock-smoke
sim_type: mock
defaults: { cores: 1, mem_mb: 0 }
matrix:
  tag: [a, b]
  sleep_sec: [1, 5]
  fail: [false, false, true]
```

CMake fixture (incremental build + cache):

```yaml
name: cmake-fixture
sim_type: cmake
repo: examples/cmake_proj
build_profile: Release
defaults: { cores: 1, target: simrun }
matrix:
  tag: [fast, slow]
  run_args: [["--n", "1"], ["--n", "200"]]
```

`builder_distribute` gang (`days`): see `examples/gang_exp.yaml` — 4 single-node tasks plus two
`nodes: 2` gangs sharing one published artifact.

ns-3 project with hooks: see `examples/ccl_ns3_template.yaml`.
