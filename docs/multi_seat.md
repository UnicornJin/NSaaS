# Multi-seat development

Every Linux node in the cluster is also a development seat: it has its own
checkout of this repository, the `nsaas` CLI, and can submit experiments as a
different `origin_host`.

## Source of truth

The internal bare repository on the control host (`~/repos/nsaas.git`) is the shared
`origin`. GitHub remains a secondary remote named `github`.

```
git clone dev@<control-host>:repos/nsaas.git ~/nsaas
cd ~/nsaas && uv tool install --editable .   # puts nsaas in ~/.local/bin
nsaas join --control http://<control>:8080 --token <token> --role dev
nsaas doctor
```

`nsaas join --role dev` only writes `~/.nsaas/config.yaml`; it never touches an
existing `~/.config/nsaas/worker.yaml` or the running worker service, so a node
can be a worker and a dev seat at the same time. On a node that is already a
worker, read the token from its own worker config instead of retyping it:

```
TOKEN=$(sed -n 's/^token: *//p' ~/.config/nsaas/worker.yaml)
nsaas join --control http://<control>:8080 --token "$TOKEN" --role dev
```

Non-interactive SSH does not source `~/.bashrc`; prefix `export
PATH="$HOME/.local/bin:$PATH"` or call `~/.local/bin/nsaas` directly.

## Daily commands

- `nsaas ls --mine` — my experiments, with `done/cached/fail/total` progress.
- `nsaas ls --host <worker-node> --status RUNNING` — what other seats are running.
- `nsaas doctor` — config, control plane auth, git sync, disk, worker service.

## Deploying from any seat

`nsaas cluster deploy` diffs `worker/` against the deployed commit. When the Go
worker did not change and both `linux/amd64` and `darwin/arm64` binaries are
already published, it skips cross-compilation and the worker roll, so seats
without a Go toolchain can still ship `control_plane/`, `adapters/` and `cli/`
changes. `--rebuild-worker` forces the full path; `--dry-run` prints the
decision without touching the cluster.

Deploy-time behaviour worth knowing:

- The control host is also a seat. `rsync` skips `.git`, so the deploy resets
  its `~/nsaas` to the deployed commit; otherwise that
  checkout would look permanently dirty.
- `nsaas cluster deploy` rewrites `nsaas-control.service`
  (`--timeout-graceful-shutdown 5`) and merges worker policy keys
  **set-if-missing** — hand-edited `max_total_workspaces` /
  `max_cached_artifacts` / `disk_floor_gb` survive. `--reset-worker-config`
  forces the defaults computed from current disk headroom.
- The guard refuses a checkout that is behind an unfetched deployed commit
  (`git pull` first) as well as one that diverged (`rebase` first); `--force`
  skips it only when a human really means it.
