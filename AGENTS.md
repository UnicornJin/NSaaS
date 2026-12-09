# AGENTS.md — the entry point for coding agents

**NSaaS** (Network Simulator as a Service) is a distributed build-and-execute platform for
network simulators (`ns-3`, `htsim`, `days`, plus generic `cmake` and `mock` workloads) running
across a heterogeneous cluster (Linux workers + macOS/Linux dev seats) over Tailscale.

This file is the contract between the repository and every coding agent (OpenCode, Claude Code,
Codex, …). It is deliberately short: it tells you **what to read**, **what must never break**,
**how to verify**, and **where the details live**. If you only read one file, read this one.

> **Harness hint.** A matching skill ships in `.opencode/skills/nsaas/SKILL.md` (mirrored at
> `.claude/skills/nsaas/` and `.agents/skills/nsaas/`). Load it with your skill tool when your
> harness supports skills; otherwise read the file. It contains copy-paste workflows and an
> `exp.yaml` reference. `AGENTS.md` wins if the two disagree.

---

## 0. Reading order

| # | Path | In git? | Read it when | Why |
| :- | :--- | :--- | :--- | :--- |
| 1 | `AGENTS.md` | yes | always | rules, invariants, commands (this file) |
| 2 | `.opencode/skills/nsaas/SKILL.md` | yes | before any task | standard workflows, pitfalls, checklists |
| 3 | `README.md` | yes | before touching UX/CLI | user-facing usage and guarantees |
| 4 | `ARCHITECTURE.md` | **no** (local-only) | before changing models, DB, API, scheduler, gang protocol, worker protocol | source of truth for wire JSON, SQLite schema, placeholders |
| 5 | `PROGRESS.md` | **no** (local-only) | before picking work / at handoff | current phase, decision log, caveats, next task |
| 6 | `docs/cluster_probe.md` | **no** (local-only) | before fabric/scheduler/deploy work | real hardware, glibc, disks, interfaces of this cluster |
| 7 | `docs/multi_seat.md` | yes | multi-seat/deploy work | internal origin, `doctor`, Go-less deploys |
| 8 | `docs/cluster_probe.example.md` | yes | writing a probe report | what a probe must capture |
| 9 | `examples/*.yaml` | yes | writing an experiment | reference specs per simulator |

**Local-only docs are not tracked on purpose (see §6).** They live in git history, so a fresh
clone or a new seat can recover them without private access:

```sh
make docs          # or: bash scripts/restore_docs.sh
```

If a local-only doc is missing and cannot be restored, say so explicitly, then fall back to the
code plus `git log --oneline -- <path>`. **Never invent schema, wire fields, or invariants.**

---

## 1. 60-second mental model

```
exp.yaml ──submit──► SourceSnapshot (tree_hash, filtered, deduped)
                          │
                          ▼
                    TaskGroup (run_hash result cache)
                    ├── BuildArtifact  (builder_distribute: one build shared by all ranks)
                    └── TaskSlot × gang_size  (rank 0..K-1, linked fate)
                          │
                          ▼
              logs + metrics.json ──► metrics.csv/parquet ──► nsaas pull
```

Ownership — respect the seams:

| Layer | Owns | Must never |
| :--- | :--- | :--- |
| `control_plane/` | spec expansion, scheduling, leases, dedup, object store, GC, metrics aggregation | execute simulator binaries; hardcode a simulator's commands |
| `adapters/` | **all** simulator/project knowledge → declarative `BuildPlan` / `RunPlan` | touch SQLite or HTTP; assume a path on a specific node |
| `worker/` | executing plans in isolated process groups, workspace sync, artifact cache, log streaming | import Python; contain a single `ns-3`/`htsim`/`days` branch |
| `cli/` | `/api/v1` client, join/doctor/deploy helpers | read the DB or the object store directly |

The pipeline is declarative end to end: **adapters render, the worker executes**. If you find
yourself adding a simulator-specific `if` in Go, stop — it belongs in `adapters/`.

---

## 2. Architectural invariants (DO NOT VIOLATE)

- **Simulator-agnostic Go worker**: never hardcode `ns-3`, `htsim`, or `days` logic in `worker/`.
  Simulator knowledge lives in `adapters/` and reaches the worker only as `BuildPlan`/`RunPlan`.
- **Process group isolation**: every child build/simulation runs in its own OS process group
  (`Setpgid: true`). Cancel, timeout and `ABORT_GANG` kill the whole group (`-pgid`) — no
  zombies, no leaked ports.
- **Strict stream isolation**: incremental build workspaces are keyed by
  `(repo_id, stream_key, build_profile)` and guarded by an OS `flock(2)` via
  `golang.org/x/sys/unix.Flock`. Never shell out to `flock(1)` (absent on macOS).
- **Role & tier enforcement**: `tier=ephemeral` nodes must never receive `gang_size > 1`.
  Gangs (`K >= 2`, generic in `K`) are co-scheduled only on `tier=stable` nodes that share the
  required `fabric`. Fabric membership — not tier alone — is the authority for gang placement.
- **Fabric advertising**: advertise only interfaces that actually reach peers. Non-L2-adjacent
  nodes advertise **only** the overlay (`tailscale`); never advertise a dangling interface.
- **Disk watermarks**: the object store (`~/.local/nsaas/store` on the control host) refuses
  writes (HTTP 507) below a **50 GB** free-space floor; every worker refuses leases below its
  `disk_floor_gb`. Assume a **single root filesystem** — there is no separate scratch disk.
- **Safe deployment**: `nsaas cluster deploy` verifies via `/api/v1/cluster/version` that local
  `HEAD` is a fast-forward descendant of the deployed commit before pushing binaries or
  restarting services. `--force` is for humans only.
- **No destructive remote actions**: never `rm -rf` outside `~/.local/nsaas` / configured NSaaS
  storage roots; never touch system-wide `systemd`; prefer `systemd --user` and `launchd`.
- **Contracts are bilateral**: any change to a wire model, DB column, or placeholder must land
  on both the Python and Go sides **and** in `ARCHITECTURE.md` in the same change.

---

## 3. Standard commands

`make` is the supported entry point; the commands below are what it runs. Run from the repo root
unless stated otherwise.

```sh
make sync          # uv sync (creates .venv)
make verify        # pytest + ruff + go vet + go test -race   ← definition of done
make test          # uv run pytest
make lint          # uv run ruff check .
make worker        # cd worker && CGO_ENABLED=0 go build -o nsaas-worker .
make worker-test   # gofmt check + go vet ./... + go test -race ./...
make docs          # restore local-only docs from git history
make e2e           # submit examples/mock_exp.yaml (needs a joined seat, see §7)
```

Notes:

- Python is managed by `uv`; never `pip install` into the venv by hand.
- `worker/` is a separate Go module (`worker/go.mod`). Go **≥ 1.22**, `CGO_ENABLED=0` always.
- `pytest` needs no cluster. Cluster commands (`submit`, `logs`, `pull`, `gc`, `deploy`) need
  `nsaas join` and a reachable control plane; use `nsaas doctor` first.
- Tests are the executable form of most invariants. If you change a state transition, lease,
  scheduler decision, dedup hash or adapter rendering, add/extend a test in the same commit.

---

## 4. Change-impact map

| You are changing | Also update / check |
| :--- | :--- |
| `control_plane/models.py`, `db.py`, `/api/v1/*` | `ARCHITECTURE.md` §3/§6, `tests/test_api.py`, matching structs in `worker/api.go` |
| Scheduler / leases / gangs | `ARCHITECTURE.md` §5, `tests/test_scheduler.py`, `tests/test_gang.py` |
| Snapshot / fingerprint / dedup | `tests/test_snapshot.py`, `tests/test_cache.py`, `tests/test_project_isolation.py` |
| An adapter (`adapters/*.py`) | `adapters/registry.py`, `tests/test_adapters.py`, an `examples/*.yaml`, `SKILL.md` reference |
| Worker exec/build/lock/GC | `procattr_*.go`, `lock.go`, `go test -race ./...`; keep the plan contract unchanged |
| CLI surface | `README.md` §2–§6, `tests/test_m4.py`/`test_m5b.py` where applicable |
| Deploy/join/service units | `cli/deploy.py`, `cli/join.py`, `docs/multi_seat.md`, `tests/test_m4.py` |
| Docs (public) | `tests/test_public_hygiene.py` must pass; placeholders only, no real hosts/IPs |

---

## 5. Definition of done

1. `make verify` is green (or, if you only touched Python, `make test lint`).
2. New behaviour has a test; no test was weakened to make CI pass.
3. Wire/DB changes are mirrored in Go **and** `ARCHITECTURE.md`.
4. `examples/` and `SKILL.md` still match reality (no stale command names).
5. `tests/test_public_hygiene.py` passes; nothing deployment-specific was committed.
6. Commit message states **what changed**, **verification run**, and **the next step**.

---

## 6. Local-only docs (why `ARCHITECTURE.md` / `PROGRESS.md` are absent)

These files are kept on the seat but **not tracked or published**:

- `ARCHITECTURE.md` — full design spec (local working copy of the source of truth).
- `PROGRESS.md` — milestone log / handoff notes for this seat.
- `docs/cluster_probe.md`, `docs/private/` — machine-specific probe data and identities.

`tests/test_public_hygiene.py` fails if any of them becomes tracked, and `.gitignore` ignores
them. Do **not** `git add -f` them. They remain in git history; `make docs` restores them.
Because `PROGRESS.md` does not travel between machines, the **commit message is the cross-machine
handoff** (§7) — write it accordingly.

---

## 7. Multi-seat / multi-account handoff

- The internal bare repository (`origin`, on the control host) is the shared source of truth;
  GitHub is a secondary mirror. Never force-push either.
- Each seat is independent: `stream_key` defaults to `<host>:<branch>`. Re-using a stream key
  across branches/nodes causes build-workspace thrash; pass `--stream` deliberately when you
  want to share an incremental workspace.
- Before submitting heavy jobs: `nsaas nodes`, `nsaas ls`, `nsaas doctor`. Do not cancel another
  seat's experiment (`nsaas cancel` kills whole process groups).
- At the end of a session: run `make verify`, update local `PROGRESS.md`, and commit with a body
  that lists completed work, verification commands, caveats and the exact next task.

---

## 8. Public-repository hygiene

The tracked tree must stay publishable:

- No real hostnames, overlay/CGNAT addresses, usernames, hardware serials, tokens or keys.
- Use placeholders in docs/examples: `<control-host>`, `<token>`, `/home/dev`.
- `.public-denylist` (git-ignored) holds this deployment's exact identifiers; the hygiene test
  uses it when present.
- `dist/`, `*.db`, `object_store/`, `slot-results/`, `*.log` and `~/.local/nsaas` state are
  never committed.

---

## 9. Safety rules for agents

- Never run destructive commands against a remote: no `rm -rf` outside NSaaS storage roots, no
  `systemctl` (system), no `launchctl` system domains, no `git push --force`.
- Before `nsaas cluster deploy`, prefer `--dry-run`; `--force` / `--allow-dirty` require a
  human's explicit instruction.
- Do not rewrite git history, rotate tokens, or change cluster config unless the user asked.
- Stop and report if a required action is ambiguous or would cross one of these lines.

---

## 10. Where to look when stuck

| Symptom | First move |
| :--- | :--- |
| `nsaas` command fails / auth error | `nsaas doctor` |
| Experiment stuck `PENDING` | `nsaas nodes` (capacity, `disk_floor`, `tier`, `fabric`) |
| Slot failed | `nsaas status <exp>` → `nsaas logs <slot> --stream stderr` |
| Build failed | `nsaas logs --build <build_hash>` (hint printed by `status`) |
| Gangs never start | both ranks must be `tier=stable` on the same `fabric`; check the fabric hold |
| `507` on submit | object store below the 50 GB floor → `nsaas gc` |
| Deploy refused | local `HEAD` behind/diverged from deployed commit, or dirty tree |
| Worker service | `journalctl --user -u nsaas-worker -n 50` / `tail ~/.local/nsaas/logs/worker.err.log` |
| Wire/schema doubt | `ARCHITECTURE.md` §3/§6 + `worker/api.go` + `control_plane/models.py` |
