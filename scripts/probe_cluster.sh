#!/bin/sh
# =============================================================================
# NSaaS Phase 0 — cluster environment probe (STRICTLY READ-ONLY)
#
# Collects hardware, OS/glibc, block devices, toolchain, service-manager and
# network-fabric facts for the local machine plus a list of remote hosts.
#
# The generated report contains hostnames, addresses and hardware details:
# treat it as testbed-private and never commit it.
#
# READ-ONLY GUARANTEE
#   No writes on the probed machines: no installs, no mkdir, no config edits,
#   no service restarts, no file creation. Writability of storage candidates is
#   inferred from `test -w` + `df` (permission checks only). Block devices are
#   listed, never touched. The only side effect is the report file written on
#   the invoking machine.
#
# USAGE
#   HOSTS="worker-1 worker-2" sh scripts/probe_cluster.sh    # probe hosts
#   HOSTS="worker-1" sh scripts/probe_cluster.sh --stdout    # ...and echo
#   sh scripts/probe_cluster.sh --remote                     # this host only
#   OUT=/tmp/p.txt HOSTS=... sh scripts/probe_cluster.sh     # override output
#
# HOSTS is mandatory; there is no default target list. The local machine is
# probed in place. The report contains hostnames/addresses - keep it private.
# =============================================================================
set -u

MODE="${1:-all}"
SELF="$0"
RAW="${OUT:-docs/cluster_probe_raw.txt}"
HOSTS="${HOSTS:-}"
LOCAL_ALIAS="${LOCAL_ALIAS:-$(hostname -s 2>/dev/null || uname -n)}"

if [ -z "$HOSTS" ] && [ "$MODE" != "--remote" ]; then
    echo "probe_cluster.sh: set HOSTS to a space-separated list of remote hosts" >&2
    echo '  e.g. HOSTS="worker-1 worker-2" sh scripts/probe_cluster.sh' >&2
    exit 2
fi
SSH_OPTS="-o BatchMode=yes -o ConnectTimeout=8 -o StrictHostKeyChecking=accept-new -o LogLevel=ERROR"

clean()   { printf '%s' "$1" | tr '\n\t' '  ' | sed 's/  */ /g; s/^ //; s/ $//'; }
emit()    { printf '%s|%s\n' "$1" "$(clean "$2")"; }
section() { printf '\n## %s\n' "$1"; }

# Interface name -> is it a physical/NIC fabric candidate? (not a container bridge)
# Kept as a literal inside each awk program: BWK awk / mawk have no eval().

probe_runtime() {
    section "runtime"
    _os="$(uname -s)"
    if [ "$_os" = "Linux" ]; then
        emit core.virt "$(systemd-detect-virt 2>/dev/null || echo unknown)"
        emit core.uptime "$(uptime 2>/dev/null | sed 's/^ *//')"
        emit core.boot_id "$(cut -c1-8 /proc/sys/kernel/random/boot_id 2>/dev/null)"
    else
        emit core.virt "n/a (darwin)"
        emit core.uptime "$(uptime 2>/dev/null | sed 's/^ *//')"
    fi
}

# ---------------------------------------------------------------------------
# 1. identity: hostname, distro, kernel, arch, libc signature
# ---------------------------------------------------------------------------
probe_identity() {
    section "identity"
    _os="$(uname -s)"
    emit core.os "$_os"
    emit core.hostname "$(hostname 2>/dev/null || uname -n)"
    emit core.kernel "$(uname -r)"
    emit core.arch "$(uname -m)"
    emit core.user "$(id -un)"
    emit core.probed_at "$(date -u +%Y-%m-%dT%H:%M:%SZ 2>/dev/null)"

    if [ "$_os" = "Darwin" ]; then
        emit core.distro "$(sw_vers -productName 2>/dev/null) $(sw_vers -productVersion 2>/dev/null) (build $(sw_vers -buildVersion 2>/dev/null))"
        emit core.libc_sig "darwin"
        emit core.libc_detail "no glibc on darwin (dyld); SDK $(xcode-select -p 2>/dev/null || echo 'not installed')"
        emit core.clang_target "$(clang --version 2>/dev/null | sed -n 's/^Target: *//p' | head -1)"
    else
        if [ -r /etc/os-release ]; then
            # shellcheck disable=SC1091
            . /etc/os-release 2>/dev/null || true
            emit core.distro "${PRETTY_NAME:-unknown}"
            emit core.distro_id "${ID:-unknown}${VERSION_ID:+ $VERSION_ID}"
        elif [ -r /etc/lsb-release ]; then
            # shellcheck disable=SC1091
            . /etc/lsb-release 2>/dev/null || true
            emit core.distro "${DISTRIB_DESCRIPTION:-unknown}"
        else
            emit core.distro "unknown (no /etc/os-release)"
        fi
        _glibc="$(ldd --version 2>/dev/null | head -1 | awk '{print $NF}')"
        if [ -n "${_glibc:-}" ]; then
            emit core.libc_sig "glibc-$_glibc"
            emit core.libc_detail "$(ldd --version 2>/dev/null | head -1)"
        else
            emit core.libc_sig "unknown"
            emit core.libc_detail "$(ldd --version 2>&1 | head -1)"
        fi
        emit core.clang_target "$(clang --version 2>/dev/null | sed -n 's/^Target: *//p' | head -1)"
    fi
}

# ---------------------------------------------------------------------------
# 2. cpu + memory
# ---------------------------------------------------------------------------
probe_hw() {
    section "cpu_mem"
    _os="$(uname -s)"
    if [ "$_os" = "Darwin" ]; then
        emit cpu.model "$(sysctl -n machdep.cpu.brand_string 2>/dev/null || echo unknown)"
        emit cpu.logical "$(sysctl -n hw.ncpu 2>/dev/null || echo unknown)"
        emit cpu.physical "$(sysctl -n hw.physicalcpu 2>/dev/null || echo unknown)"
        emit cpu.perf_cores "$(sysctl -n hw.perflevel0.logicalcpu 2>/dev/null || echo n/a)"
        emit cpu.eff_cores "$(sysctl -n hw.perflevel1.logicalcpu 2>/dev/null || echo n/a)"
        _mem_bytes="$(sysctl -n hw.memsize 2>/dev/null || echo 0)"
        emit mem.total_mb "$(( _mem_bytes / 1048576 ))"
        _phys="$(top -l 1 -n 0 2>/dev/null | awk '/^PhysMem/{print}')"
        emit mem.physmem_raw "$_phys"
        _unused="$(printf '%s' "$_phys" | sed -n 's/.*[,(] *\([0-9.]*\) *[MG] unused.*/\1/p')"
        _unit="$(printf '%s' "$_phys" | sed -n 's/.*[,(] *[0-9.]* *\([MG]\) unused.*/\1/p')"
        if [ -n "${_unused:-}" ]; then
            if [ "$_unit" = "G" ]; then
                emit mem.avail_mb "$(awk -v v="$_unused" 'BEGIN{printf "%d", v*1024}')"
            else
                emit mem.avail_mb "$_unused"
            fi
        else
            emit mem.avail_mb "unknown"
        fi
        emit mem.swap "$(sysctl -n vm.swapusage 2>/dev/null || echo unknown)"
    else
        _model="$(awk -F': ' '/^model name/{print $2; exit}' /proc/cpuinfo 2>/dev/null)"
        [ -z "${_model:-}" ] && _model="$(lscpu 2>/dev/null | sed -n 's/^Model name: *//p' | head -1)"
        emit cpu.model "${_model:-unknown}"
        emit cpu.logical "$(nproc 2>/dev/null || getconf _NPROCESSORS_ONLN 2>/dev/null || echo unknown)"
        emit cpu.physical "$(lscpu 2>/dev/null | sed -n 's/^Core(s) per socket: *//p' | head -1)"
        emit cpu.sockets "$(lscpu 2>/dev/null | sed -n 's/^Socket(s): *//p' | head -1)"
        _t="$(awk '/^MemTotal:/{print $2}' /proc/meminfo 2>/dev/null)"
        _a="$(awk '/^MemAvailable:/{print $2}' /proc/meminfo 2>/dev/null)"
        emit mem.total_mb "$(( ${_t:-0} / 1024 ))"
        emit mem.avail_mb "$(( ${_a:-0} / 1024 ))"
        emit mem.swap "$(awk '/^SwapTotal:/{printf "total=%dMB ", $2/1024} /^SwapFree:/{printf "free=%dMB", $2/1024}' /proc/meminfo 2>/dev/null)"
    fi
}

# ---------------------------------------------------------------------------
# 3. disks: mounts, block devices, writable storage-root candidates
# ---------------------------------------------------------------------------
probe_disk() {
    section "disk"
    df -P -k 2>/dev/null | awk 'NR>1 {
        fs=$1; tot=$2; av=$4; pc=$5; m=$6;
        for (i=7; i<=NF; i++) m=m" "$i;
        printf "disk|%s|%s|%d|%d|%s\n", m, fs, tot/1048576, av/1048576, pc
    }'

    section "block_devices"
    if command -v lsblk >/dev/null 2>&1; then
        lsblk -b -o NAME,SIZE,TYPE,FSTYPE,MOUNTPOINT 2>/dev/null | grep -v ' loop' |
            awk 'NR==1{next} {printf "blk|%s|%.0fGB|%s|%s|%s\n", $1, $2/1073741824, $3, $4, (NF>=5?$5:"-")}'
    else
        df -h 2>/dev/null | tail -n +2 | awk '{printf "blk|%s|-|-|-|%s\n", $1, $NF}'
    fi

    section "storage_candidates"
    for _d in /data /mnt /opt /var/tmp /tmp /home "${HOME:-}" "${HOME:-}/.local" /System/Volumes/Data; do
        [ -z "$_d" ] && continue
        [ -d "$_d" ] || continue
        if [ -w "$_d" ]; then _w="rw"; else _w="ro"; fi
        _av="$(df -P -k "$_d" 2>/dev/null | awk 'NR==2{printf "%d", $4/1048576}')"
        _tot="$(df -P -k "$_d" 2>/dev/null | awk 'NR==2{printf "%d", $2/1048576}')"
        emit "path.$_d" "$_w total=${_tot:-?}GB avail=${_av:-?}GB"
    done
}

# ---------------------------------------------------------------------------
# 4. toolchains
# ---------------------------------------------------------------------------
tool_ver() {
    _name="$1"
    shift
    if command -v "$_name" >/dev/null 2>&1; then
        _out="$("$@" 2>&1 | head -1)"
        [ -z "$_out" ] && _out="present (no version output)"
        emit "tool.$_name" "$_out"
    else
        emit "tool.$_name" "MISSING"
    fi
}

probe_tools() {
    section "toolchain"
    tool_ver git        git --version
    tool_ver go         go version
    tool_ver python3    python3 -V
    tool_ver python3.11 python3.11 -V
    tool_ver python3.12 python3.12 -V
    tool_ver uv         uv --version
    tool_ver pip3       pip3 --version
    tool_ver gcc        gcc --version
    tool_ver g++        g++ --version
    tool_ver clang      clang --version
    tool_ver cmake      cmake --version
    tool_ver ninja      ninja --version
    tool_ver make       make --version
    tool_ver pkg-config pkg-config --version
    tool_ver cargo      cargo --version
    tool_ver rustc      rustc --version
    tool_ver zstd       zstd --version
    tool_ver rsync      rsync --version
    tool_ver tar        tar --version
    tool_ver docker     docker --version
    tool_ver flock      flock --version
    tool_ver iperf3     iperf3 --version
    tool_ver ethtool    ethtool --version
    tool_ver jq         jq --version
    tool_ver curl       curl --version

    # flock backs the build-workspace locking invariant (AGENTS.md §2)
    if command -v flock >/dev/null 2>&1; then
        emit tool.flock_usable "yes"
    else
        emit tool.flock_usable "NO (Linux: util-linux; macOS: brew install flock, or use fcntl/advisory locks)"
    fi

    # tools that may live outside the non-interactive SSH PATH
    for _f in "$HOME/.local/bin/uv" "$HOME/go/bin/go" /usr/local/go/bin/go "$HOME/.cargo/bin/cargo" "$HOME/.cargo/bin/rustc"; do
        [ -x "$_f" ] && emit "tool.outside_path.$(basename "$_f")" "$_f"
    done

    if command -v docker >/dev/null 2>&1; then
        if docker info >/dev/null 2>&1; then
            emit svc.docker_daemon "reachable"
        else
            emit svc.docker_daemon "installed, daemon unreachable / no permission"
        fi
    else
        emit svc.docker_daemon "n/a (docker missing)"
    fi
}

# ---------------------------------------------------------------------------
# 5. service manager, firewall, tailscale topology
# ---------------------------------------------------------------------------
probe_services() {
    section "service_manager"
    _os="$(uname -s)"
    if [ "$_os" = "Linux" ]; then
        if command -v systemctl >/dev/null 2>&1; then
            emit svc.systemd_version "$(systemctl --version 2>/dev/null | head -1)"
            if systemctl --user show-environment >/dev/null 2>&1; then
                emit svc.systemd_user "available"
            else
                emit svc.systemd_user "unavailable (no user bus / XDG_RUNTIME_DIR)"
            fi
            emit svc.linger "$(loginctl show-user "$(id -un)" -p Linger --value 2>/dev/null || echo unknown)"
            emit svc.user_manager_state "$(systemctl --user is-system-running 2>&1 | head -1)"
        else
            emit svc.systemd_version "MISSING"
            emit svc.systemd_user "unavailable"
            emit svc.linger "unknown"
        fi
        emit fw.ufw_service "$(systemctl is-active ufw 2>/dev/null || echo inactive)"
    else
        emit svc.systemd_version "n/a (darwin)"
        emit svc.systemd_user "n/a (darwin, use launchd)"
        emit svc.linger "n/a (darwin)"
        emit svc.launchd_uid "$(id -u)"
        emit svc.launchd_agents "$([ -d "${HOME:-}/Library/LaunchAgents" ] && echo 'LaunchAgents dir present' || echo 'no LaunchAgents dir')"
        emit fw.alf "$(defaults read /Library/Preferences/com.apple.alf globalstate 2>/dev/null || echo unknown)"
    fi

    section "tailscale"
    if command -v tailscale >/dev/null 2>&1; then
        emit ts.ip4 "$(tailscale ip -4 2>/dev/null | head -1)"
        emit ts.version "$(tailscale version 2>/dev/null | head -1)"
        emit ts.self "$(tailscale status 2>/dev/null | head -1)"
    else
        emit ts.ip4 "MISSING (no tailscale CLI)"
    fi
}

# ---------------------------------------------------------------------------
# 6. network: interfaces, IPv4, MTU, link speed, fabric classification
# ---------------------------------------------------------------------------
probe_network() {
    section "network"
    _os="$(uname -s)"
    if [ "$_os" = "Darwin" ]; then
        ifconfig -a 2>/dev/null | awk '
            /^[a-zA-Z0-9]+:/ { ifc=$1; sub(":","",ifc) }
            /^[[:space:]]*inet / { printf "net.ipv4|%s|%s\n", ifc, $2 }
            /mtu / { for (i=1;i<=NF;i++) if ($i=="mtu") printf "net.mtu|%s|%s\n", ifc, $(i+1) }
        '
        emit net.default_route "$(route -n get default 2>/dev/null | awk '/gateway|interface/{printf "%s=%s ", $1, $2}')"
    else
        ip -4 -o addr show 2>/dev/null | awk '{printf "net.ipv4|%s|%s\n", $2, $4}'
        emit net.default_route "$(ip route show default 2>/dev/null | head -1)"
        for _i in /sys/class/net/*; do
            _n="$(basename "$_i")"
            [ -r "$_i/mtu" ] && emit "net.mtu.$_n" "$(cat "$_i/mtu" 2>/dev/null)"
            [ -r "$_i/speed" ] && emit "net.speed.$_n" "$(cat "$_i/speed" 2>/dev/null) Mb/s"
            [ -r "$_i/operstate" ] && emit "net.state.$_n" "$(cat "$_i/operstate" 2>/dev/null)"
        done
    fi

    section "fabric_classification"
    if [ "$_os" = "Darwin" ]; then
        ifconfig -a 2>/dev/null | awk '
            /^[a-zA-Z0-9]+:/ { ifc=$1; sub(":","",ifc) }
            /^[[:space:]]*inet / {
                ip=$2; if (ip=="127.0.0.1") next;
                if (ifc ~ /^(lo|docker|br-|veth|virbr|lxc|cni|flannel|kube|tap|tun|wg|zt|utun|ipsec|gif|stf|awdl|llw|ap[0-9]|anpi|bridge|tailscale)/) next;
                split(ip,o,".");
                cgnat = (o[1]==100 && o[2]>=64 && o[2]<=127);
                priv  = (o[1]==10) || (o[1]==192&&o[2]==168) || (o[1]==172&&o[2]>=16&&o[2]<=31);
                if (cgnat)     printf "net.tailscale_ip|%s|%s\n", ip, ifc;
                else if (priv) printf "net.lan_ip|%s|%s\n", ip, ifc;
                else           printf "net.public_ip|%s|%s\n", ip, ifc;
            }'
    else
        ip -4 -o addr show 2>/dev/null | awk '
            {
                ifc=$2; ip=$4; sub(/\/.*/,"",ip);
                if (ip=="127.0.0.1") next;
                if (ifc ~ /^(lo|docker|br-|veth|virbr|lxc|cni|flannel|kube|tap|tun|wg|zt|utun|ipsec|gif|stf|awdl|llw|ap[0-9]|anpi|bridge|tailscale)/) next;
                split(ip,o,".");
                cgnat = (o[1]==100 && o[2]>=64 && o[2]<=127);
                priv  = (o[1]==10) || (o[1]==192&&o[2]==168) || (o[1]==172&&o[2]>=16&&o[2]<=31);
                if (cgnat)     printf "net.tailscale_ip|%s|%s\n", ip, ifc;
                else if (priv) printf "net.lan_ip|%s|%s\n", ip, ifc;
                else           printf "net.public_ip|%s|%s\n", ip, ifc;
            }'
    fi

    section "arp_neighbors"
    if [ "$_os" = "Darwin" ]; then
        arp -an 2>/dev/null | awk 'NR<=12'
    else
        ip neigh show 2>/dev/null | awk '{ ifc=$3; if (ifc ~ /^(docker|br-|veth|virbr|lxc|cni)/) next; print }' | head -12
    fi

    section "routing_detail"
    if [ "$_os" = "Darwin" ]; then
        netstat -rn -f inet 2>/dev/null | awk 'NR<=12'
    else
        ip route show 2>/dev/null | head -12
    fi
}

# ---------------------------------------------------------------------------
probe_host() {
    section "meta"
    emit probe.host_label "${PROBE_LABEL:-$(hostname 2>/dev/null)}"
    emit probe.mode "${PROBE_MODE:-remote}"
    probe_identity
    probe_runtime
    probe_hw
    probe_disk
    probe_tools
    probe_services
    probe_network
}

# --remote: executed on the target machine (piped over ssh / run locally) -----
if [ "$MODE" = "--remote" ]; then
    probe_host
    exit 0
fi

# ---------------------------------------------------------------------------
# orchestrator (runs only on the invoking machine)
# ---------------------------------------------------------------------------
is_local() {
    _h="$1"
    [ "$_h" = "$LOCAL_ALIAS" ] && return 0
    [ "$_h" = "localhost" ] && return 0
    for _n in "$(hostname 2>/dev/null)" "$(hostname -s 2>/dev/null)"; do
        [ -n "$_n" ] && [ "$_h" = "$_n" ] && return 0
    done
    return 1
}

probe_one() {
    _h="$1"
    printf '\n### HOST %s\n' "$_h"
    if is_local "$_h"; then
        PROBE_LABEL="$_h" PROBE_MODE="local" LC_ALL=C \
            sh -s -- --remote < "$SELF" 2>/dev/null || printf 'probe.error|local probe failed\n'
    else
        ssh $SSH_OPTS "$_h" 'PROBE_MODE=ssh sh -s -- --remote' < "$SELF" 2>/dev/null \
            || printf 'probe.error|ssh probe failed or host unreachable\n'
    fi
}

# ---- helpers reading back the per-host records ------------------------------
host_field() {  # host_field <host> <key> -> first value
    awk -v h="### HOST $1" -v k="$2" '
        $0 == h { f=1; next }
        /^### HOST / { f=0 }
        f && index($0, k "|") == 1 { split($0,a,"|"); print a[2]; exit }
    ' "$RAW"
}

host_lan_ips() {  # unique physical RFC1918 IPv4s recorded for a host
    awk -v h="### HOST $1" '
        $0 == h { f=1; next }
        /^### HOST / { f=0 }
        f && /^net\.lan_ip\|/ { split($0,a,"|"); print a[2] }
    ' "$RAW" | sort -u
}

same_24() { [ "$(printf '%s' "$1" | cut -d. -f1-3)" = "$(printf '%s' "$2" | cut -d. -f1-3)" ]; }

ping_once() {  # ping_once <from_host> <target_ip> <label>
    _from="$1"; _ip="$2"; _lbl="$3"
    if [ "$(host_field "$_from" core.os)" = "Darwin" ]; then
        _args="-c 3 -i 0.2 -W 1000"
    else
        _args="-c 3 -i 0.2 -W 1"
    fi
    if is_local "$_from"; then
        _res="$(ping $_args "$_ip" 2>&1 </dev/null)"
    else
        _res="$(ssh $SSH_OPTS "$_from" "ping $_args $_ip" 2>&1 </dev/null)"
    fi
    _loss="$(printf '%s' "$_res" | sed -n 's/.*, \([0-9.]*\)% packet loss.*/\1/p' | head -1)"
    _avg="$(printf '%s' "$_res" | sed -n 's|.*min/avg/max[a-z/]* = [0-9.]*/\([0-9.]*\)/.*|\1|p' | head -1)"
    [ -z "${_loss:-}" ] && _loss="unknown"
    [ -z "${_avg:-}" ]  && _avg="n/a"
    printf 'ping|%s|%s|%s|loss=%s%%|avg=%s ms\n' "$_from" "$_ip" "$_lbl" "$_loss" "$_avg"
}

fabric_tests() {
    section "fabric_tests"
    _all="$LOCAL_ALIAS $HOSTS"
    # unordered host pairs, each direction probed once
    _pairs="$(awk -v s="$_all" 'BEGIN{n=split(s,a," "); for(i=1;i<=n;i++) for(j=i+1;j<=n;j++) print a[i] " " a[j]}')"
    printf '%s\n' "$_pairs" | while read -r _a _b; do
        [ -n "${_a:-}" ] && [ -n "${_b:-}" ] || continue
        for _ipb in $(host_lan_ips "$_b"); do
            ping_once "$_a" "$_ipb" "$_a->$_b"
        done
        for _ipa in $(host_lan_ips "$_a"); do
            ping_once "$_b" "$_ipa" "$_b->$_a"
        done
    done

    # tailscale path baseline, for contrast with the physical links
    section "tailscale_paths"
    for _h in $HOSTS; do
        _ts="$(host_field "$_h" ts.ip4)"
        [ -n "${_ts:-}" ] || continue
        ping_once "$LOCAL_ALIAS" "$_ts" "tailscale $LOCAL_ALIAS->$_h"
    done
}

# ---- run --------------------------------------------------------------------
mkdir -p "$(dirname "$RAW")" 2>/dev/null || true
{
    printf '# NSaaS Phase 0 raw cluster probe\n'
    printf '# generated_at: %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ 2>/dev/null)"
    printf '# invoking_host: %s (%s/%s)\n' "$(hostname 2>/dev/null)" "$(uname -s)" "$(uname -m)"
    printf '# targets: %s %s\n' "$LOCAL_ALIAS" "$HOSTS"
    for _h in $LOCAL_ALIAS $HOSTS; do
        probe_one "$_h"
    done
} > "$RAW" 2>&1

{ printf '\n### FABRIC\n'; fabric_tests; } >> "$RAW" 2>&1

printf 'raw probe written to %s\n' "$RAW"
if [ "$MODE" = "--stdout" ]; then cat "$RAW"; fi
exit 0
