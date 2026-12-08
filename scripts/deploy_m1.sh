#!/usr/bin/env bash
# =============================================================================
# NSaaS Milestone 1 deployment
#
#   workspace host (dev)  --cross-compile-->  linux/amd64 worker binary
#   node-a           : control plane (systemd --user) + worker  [rack-lan, tailscale]
#   node-b           : worker (systemd --user)                  [rack-lan, tailscale]
#   node-c : worker (systemd --user)                  [tailscale only]
#
# Fabric / reservation values come from docs/cluster_probe.md:
#   * node-c is NOT L2-adjacent to the eva rack -> tailscale only,
#     reserve_cpu=4, reserve_mem_mb=8192, nice_level=10, disk_floor_gb=15.
#   * node-a keeps 4 cores / 8 GiB for the control plane.
#   * 198.51.100.0/24 on node-a is dangling and is never advertised.
#
# Everything is installed under $HOME (~/.local, ~/.config, user systemd units).
# Nothing outside the NSaaS roots is touched and no system-wide service changes.
# =============================================================================
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

CONTROL_HOST="${CONTROL_HOST:-node-a}"
WORKERS="${WORKERS:-node-a node-b node-c}"
REMOTE_DIR="${REMOTE_DIR:-nsaas}"
TOKEN_FILE="${TOKEN_FILE:-$HOME/.nsaas/token}"
CONTROL_TS_IP="${CONTROL_TS_IP:-192.0.2.10}"
CONTROL_PORT="${CONTROL_PORT:-8080}"

log()  { printf '\033[1;36m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m[warn]\033[0m %s\n' "$*"; }

# ---------------------------------------------------------------------------
# 1. cluster token (generated once, reused afterwards)
# ---------------------------------------------------------------------------
mkdir -p "$(dirname "$TOKEN_FILE")"
if [[ ! -s "$TOKEN_FILE" ]]; then
    log "generating a new cluster token at $TOKEN_FILE"
    openssl rand -hex 32 > "$TOKEN_FILE"
    chmod 600 "$TOKEN_FILE"
fi
TOKEN="$(tr -d '\n' < "$TOKEN_FILE")"
COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"

# ---------------------------------------------------------------------------
# 2. cross-compile the worker (static, zero CGO)
# ---------------------------------------------------------------------------
log "cross-compiling nsaas-worker (linux/amd64, CGO_ENABLED=0)"
mkdir -p dist
( cd worker && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags "-s -w" -o ../dist/nsaas-worker-linux-amd64 . )
if command -v file >/dev/null 2>&1; then
    file dist/nsaas-worker-linux-amd64 | sed 's/^/    /'
fi

# ---------------------------------------------------------------------------
# 3. ship the sources to the control host and bring up the control plane
# ---------------------------------------------------------------------------
log "syncing sources to $CONTROL_HOST:~/$REMOTE_DIR"
rsync -az \
    --exclude '.git' --exclude '.venv' --exclude 'dist' --exclude '__pycache__' \
    --exclude '.pytest_cache' --exclude '.ruff_cache' --exclude '.mypy_cache' \
    --exclude 'nsaas-results' \
    ./ "$CONTROL_HOST:$REMOTE_DIR/"

log "installing control plane service on $CONTROL_HOST"
ssh "$CONTROL_HOST" "TOKEN='$TOKEN' COMMIT='$COMMIT' REMOTE_DIR='$REMOTE_DIR' bash -s" <<'REMOTE'
set -euo pipefail
export PATH="$HOME/.local/bin:$PATH"
cd "$HOME/$REMOTE_DIR"

uv python install 3.12 >/dev/null
uv sync --python 3.12 --quiet

mkdir -p "$HOME/.config/nsaas" "$HOME/.local/nsaas/store" "$HOME/.local/nsaas/work"
cat > "$HOME/.config/nsaas/control.env" <<ENV
NSAAS_DATA_DIR=$HOME/.local/nsaas
NSAAS_STORE_DIR=$HOME/.local/nsaas/store
NSAAS_STORE_FLOOR_GB=50
NSAAS_TOKEN=$TOKEN
NSAAS_DEPLOYED_COMMIT=$COMMIT
ENV
chmod 600 "$HOME/.config/nsaas/control.env"

mkdir -p "$HOME/.config/systemd/user"
cat > "$HOME/.config/systemd/user/nsaas-control.service" <<UNIT
[Unit]
Description=NSaaS Control Plane
After=network-online.target

[Service]
Type=simple
WorkingDirectory=$HOME/$REMOTE_DIR
EnvironmentFile=$HOME/.config/nsaas/control.env
ExecStart=$HOME/$REMOTE_DIR/.venv/bin/python -m uvicorn control_plane.app:create_app --factory --host 0.0.0.0 --port 8080
Restart=always
RestartSec=2

[Install]
WantedBy=default.target
UNIT

systemctl --user daemon-reload
systemctl --user enable nsaas-control.service >/dev/null 2>&1 || true
systemctl --user restart nsaas-control.service
REMOTE

log "waiting for /healthz on $CONTROL_HOST"
for attempt in $(seq 1 30); do
    if ssh "$CONTROL_HOST" "curl -fsS --max-time 3 http://127.0.0.1:$CONTROL_PORT/healthz" >/dev/null 2>&1; then
        ssh "$CONTROL_HOST" "curl -fsS --max-time 3 http://127.0.0.1:$CONTROL_PORT/healthz" | sed 's/^/    /'
        break
    fi
    if [[ "$attempt" -eq 30 ]]; then
        warn "control plane did not become healthy; check: ssh $CONTROL_HOST journalctl --user -u nsaas-control -n 50"
        exit 1
    fi
    sleep 1
done

# ---------------------------------------------------------------------------
# 4. install the worker on every node
# ---------------------------------------------------------------------------
install_worker() {
    local node="$1" roles="$2" tier="$3" fabrics="$4" reserve_cpu="$5" \
          reserve_mem="$6" nice="$7" floor="$8" control_url="$9" max_streams="${10:-3}" \
          simulators="${11:-mock, cmake, ns3, htsim}"
    local cfg
    cfg="$(mktemp)"
    cat > "$cfg" <<YAML
node_id: $node
control_url: $control_url
token: $TOKEN
tier: $tier
roles: [$roles]
fabrics:
$fabrics
simulators: [$simulators]
work_dir: ~/.local/nsaas/work
reserve_cpu: $reserve_cpu
reserve_mem_mb: $reserve_mem
disk_floor_gb: $floor
nice_level: $nice
control_port: 8099
heartbeat_sec: 5
poll_wait_sec: 20
max_build_streams: $max_streams
build_lock_wait_sec: 1800
build_timeout_sec: 3600
YAML

    log "installing worker on $node (tier=$tier, reserve=${reserve_cpu}c/${reserve_mem}MB, floor=${floor}GB, streams=$max_streams)"
    # Stop first: replacing a running binary fails with ETXTBSY.
    ssh "$node" 'systemctl --user stop nsaas-worker.service 2>/dev/null || true; mkdir -p ~/.local/bin ~/.config/nsaas ~/.local/nsaas/work'
    scp -q dist/nsaas-worker-linux-amd64 "$node:.local/bin/nsaas-worker"
    scp -q "$cfg" "$node:.config/nsaas/worker.yaml"
    rm -f "$cfg"
    ssh "$node" 'chmod +x ~/.local/bin/nsaas-worker && chmod 600 ~/.config/nsaas/worker.yaml'

    ssh "$node" 'bash -s' <<'REMOTE'
set -euo pipefail
mkdir -p "$HOME/.config/systemd/user"
cat > "$HOME/.config/systemd/user/nsaas-worker.service" <<UNIT
[Unit]
Description=NSaaS Worker
After=network-online.target

[Service]
Type=simple
ExecStart=$HOME/.local/bin/nsaas-worker --config $HOME/.config/nsaas/worker.yaml
Restart=always
RestartSec=2

[Install]
WantedBy=default.target
UNIT
systemctl --user daemon-reload
systemctl --user enable nsaas-worker.service >/dev/null 2>&1 || true
systemctl --user restart nsaas-worker.service
REMOTE
}

# node-a: control + worker, 100 GbE rack-lan on 198.51.100.1
install_worker "node-a" "control, worker" "stable" \
"  rack-lan: 198.51.100.1
  tailscale: 192.0.2.10" \
    4 8192 0 50 "http://127.0.0.1:$CONTROL_PORT" 3 "mock, cmake, ns3, htsim, days"

# node-b: worker, 100 GbE rack-lan on 198.51.100.2, talks to the control plane over rack-lan
install_worker "node-b" "worker" "stable" \
"  rack-lan: 198.51.100.2
  tailscale: 192.0.2.11" \
    0 1024 0 50 "http://198.51.100.1:$CONTROL_PORT" 3 "mock, cmake, ns3, htsim, days"

# node-c: tailscale only (isolated L2), desktop headroom reserved
install_worker "node-c" "worker" "stable" \
"  tailscale: 192.0.2.12" \
    4 8192 10 15 "http://$CONTROL_TS_IP:$CONTROL_PORT" 1 "mock, cmake, ns3, htsim"

# ---------------------------------------------------------------------------
# 5. local CLI configuration + smoke check
# ---------------------------------------------------------------------------
log "writing ~/.nsaas/config.yaml"
umask 077
cat > "$HOME/.nsaas/config.yaml" <<YAML
control_url: http://$CONTROL_TS_IP:$CONTROL_PORT
token: $TOKEN
YAML
chmod 600 "$HOME/.nsaas/config.yaml"
umask 022

log "waiting for workers to register"
for attempt in $(seq 1 30); do
    online="$(curl -fsS --max-time 5 -H "Authorization: Bearer $TOKEN" \
        "http://$CONTROL_TS_IP:$CONTROL_PORT/api/v1/cluster/nodes" 2>/dev/null \
        | python3 -c 'import json,sys; d=json.load(sys.stdin); print(sum(1 for n in d if n["status"]=="ONLINE"))' 2>/dev/null || echo 0)"
    total="$(echo "$WORKERS" | wc -w | tr -d " ")"; printf '    online workers: %s/%s\n' "$online" "$total"
    if [[ "$online" == "$total" ]]; then
        break
    fi
    if [[ "$attempt" -eq 30 ]]; then
        warn "not all workers registered; check: ssh <node> journalctl --user -u nsaas-worker -n 50"
        exit 1
    fi
    sleep 2
done

log "done. Try:  uv run nsaas nodes"
