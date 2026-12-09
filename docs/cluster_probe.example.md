# Cluster probe — what to record (template)

> **Never commit a filled-in probe report.** Real hostnames, addresses, hardware
> serials and operator accounts are testbed information. Keep the generated report
> under `docs/private/` (git-ignored) or outside the repository entirely.

`scripts/probe_cluster.sh` performs a strictly read-only inventory of every machine
(no installs, writes, config edits or service restarts). Run it once before onboarding
a deployment:

```sh
HOSTS="worker-1 worker-2" LOCAL_ALIAS="$(hostname -s)" \
  sh scripts/probe_cluster.sh --stdout > docs/private/cluster_probe.txt
```

It requires password-less SSH to the listed hosts. The local machine is probed
directly and is not required to be in `HOSTS`.

## Fields that matter for scheduling

| Group | Fields | Why NSaaS cares |
| :--- | :--- | :--- |
| identity | OS, kernel, arch, libc signature | `env_sig` compatibility for shared artifacts |
| CPU / RAM | logical CPUs, total/free memory | memory-aware `{JOBS}`, headroom scoring |
| disk | root filesystem size/free, extra disks | `disk_floor_gb`; NSaaS assumes a single root FS unless told otherwise |
| toolchain | git, go, python, cargo, cmake, ninja, zstd, rsync, `flock(2)` | which simulators a node can build/run |
| service manager | `systemd --user` / `launchd`, linger state | whether worker services survive logout |
| fabrics | interface CIDR, link speed, reachability between nodes | `fabric` tags and gang eligibility |
| virtualization | bare metal vs VM/container | CPU pinning / noisy-neighbour expectations |

## Interpreting the results

- Two nodes may only form a gang if they **share a fabric tag** and can actually reach
  each other on it; `tier=stable` alone is not sufficient.
- A node that is not L2-adjacent to the fast fabric must advertise **only** the
  overlay; otherwise the scheduler will place gangs that cannot communicate.
- Never advertise a dangling or unpeered interface.
- Record the minimum free disk and derive `disk_floor_gb` from it; the object store
  refuses writes below its own floor (HTTP 507).
