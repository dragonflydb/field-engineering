"""Install and control dragonfly on remote Linux VMs over ssh, one systemd service per port.

Relies on the local ssh client and its config/agent, and on passwordless sudo on the VM.
"""

import shlex
import urllib.request

RELEASES_URL = "https://github.com/dragonflydb/dragonfly/releases"

# Drops binaries that no unit file, ours or not, runs.
PRUNE_BINARIES = r"""
for b in /usr/local/bin/dragonfly /usr/local/bin/dragonfly-v*; do
  if [ -e "$b" ] && ! grep -rqs "ExecStart=$b " /etc/systemd/system; then
    rm -f "$b"
    echo "removed unused $b"
  fi
done
"""

# Converges on every run: skips the download when the version is already installed and
# restarts the service only when the binary or unit file changed.
INSTALL_SCRIPT = r"""
set -euo pipefail
version=$1 port=$2 flags=$3 ssd_path=${4:-} bgsave_path=${5:-}
service=dragonfly-$port
# Backups go in a per-service subdirectory
snap_dir=${bgsave_path:+$bgsave_path/$service}
snap_dir=${snap_dir:-/var/lib/$service}
# Refuse before changing anything if another process (not our service) holds the port
# (reads /proc/net/tcp directly, so it works without ss/netstat; state 0A = LISTEN)
listening=$(awk -v p="$(printf ':%04X' "$port")" '$4 == "0A" && substr($2, length($2) - 4) == p' /proc/net/tcp /proc/net/tcp6 2>/dev/null)
if [ -n "$listening" ] && ! systemctl is-active --quiet "$service"; then
  echo "port $port is already in use on this VM by another process"
  ss -ltnpH "sport = :$port" 2>/dev/null || true
  echo "nothing was changed: choose another port, or stop that process first"
  exit 1
fi
# An unmounted SSD path would fill the root disk
if [ -n "$ssd_path" ] && ! mountpoint -q "$ssd_path"; then
  echo "$ssd_path is not a mounted filesystem: mount the SSD first"
  echo "nothing was changed"
  exit 1
fi
# Tier files need room; count space they already use
tiered=$(sed -nE 's/.*--tiered_max_file_size=([0-9]+)G.*/\1/p' <<<"$flags")
if [ -n "$tiered" ]; then
  dir=${ssd_path:-/var/lib}
  free=$(df -Pk "$dir" | awk 'NR == 2 {print $4}')
  own=$( { du -sk "$dir/$service" 2>/dev/null || echo 0; } | cut -f1)
  if [ $((free + own)) -lt $((tiered * 1048576)) ]; then
    echo "only $(((free + own) / 1048576))GB free on $dir for ${tiered}GB of SSD"
    echo "nothing was changed"
    exit 1
  fi
fi
# Dragonfly needs 256MiB of maxmemory per thread (one thread per CPU unless --proactor_threads is set)
maxmemory=$(sed -nE 's/.*--maxmemory=([^ ]+).*/\1/p' <<<"$flags")
if [ -n "$maxmemory" ]; then
  threads=$(sed -nE 's/.*--proactor_threads=([0-9]+).*/\1/p' <<<"$flags")
  [ "${threads:-0}" -gt 0 ] || threads=$(nproc)
  need=$(awk -v mm="$maxmemory" -v t="$threads" 'BEGIN {
    if (!match(mm, /^[0-9.]+/)) exit
    n = substr(mm, 1, RLENGTH); u = toupper(substr(mm, RLENGTH + 1)); sub(/I?B$/, "", u)
    m = u == "" ? 1 : u == "K" ? 2^10 : u == "M" ? 2^20 : u == "G" ? 2^30 : u == "T" ? 2^40 : 0
    if (m && n * m < t * 2^28) print (t % 4 ? t * 256 "M" : t / 4 "G")
  }')
  if [ -n "$need" ]; then
    echo "$maxmemory is too small for $threads threads: use ≥$need"
    exit 1
  fi
fi
case "$(uname -m)" in
  x86_64) arch=x86_64 ;;
  aarch64|arm64) arch=aarch64 ;;
  *) echo "unsupported architecture: $(uname -m)"; exit 1 ;;
esac
# One binary per version; instances may differ
bin=/usr/local/bin/dragonfly-$version
changed=0
if "$bin" --version 2>/dev/null | grep -qF -- "$version-"; then
  echo "dragonfly $version already installed"
else
  echo "downloading dragonfly $version ($arch)"
  tmp=$(mktemp -d)
  curl -fsSL "RELEASES_URL/download/$version/dragonfly-$arch.tar.gz" | tar xz -C "$tmp"
  install -m 755 "$tmp/dragonfly-$arch" "$bin"
  rm -rf "$tmp"
  changed=1
fi
id dragonfly >/dev/null 2>&1 || useradd --system --no-create-home --shell /usr/sbin/nologin dragonfly
install -d -o dragonfly -g dragonfly /var/lib/$service
[ -z "$ssd_path" ] || install -d -o dragonfly -g dragonfly "$ssd_path/$service"
install -d -o dragonfly -g dragonfly "$snap_dir"
# Wait for the SSD mount; refuse to start without it
mount_unit=${ssd_path:+$'\n'RequiresMountsFor=$ssd_path}
mount_check=${ssd_path:+$'\n'ExecStartPre=$(command -v mountpoint) -q $ssd_path}
unit=/etc/systemd/system/$service.service
new=$(mktemp)
cat > "$new" <<UNIT
[Unit]
Description=Dragonfly on port $port
After=network-online.target
Wants=network-online.target$mount_unit

[Service]
ExecStart=$bin --port=$port --bind=0.0.0.0 --dir=$snap_dir $flags$mount_check
User=dragonfly
LimitMEMLOCK=infinity
LimitNOFILE=65535
Restart=on-failure

[Install]
WantedBy=multi-user.target
UNIT
if cmp -s "$new" "$unit"; then
  rm "$new"
else
  install -m 600 "$new" "$unit" && rm "$new"
  echo "wrote $unit"
  changed=1
fi
systemctl daemon-reload
systemctl enable --quiet "$service"
if [ "$changed" = 1 ]; then systemctl restart "$service"; else systemctl start "$service"; fi
sleep 2
if ! systemctl is-active --quiet "$service"; then
  journalctl -u "$service" -n 20 --no-pager
  exit 1
fi
echo "$service is running"
""".replace("RELEASES_URL", RELEASES_URL) + PRUNE_BINARIES


# Removes one port's service and data. The dragonfly user goes with the last service.
UNINSTALL_SCRIPT = r"""
set -euo pipefail
port=$1 ssd_path=${2:-}
service=dragonfly-$port
systemctl disable --now --quiet "$service" 2>/dev/null || true
rm -f "/etc/systemd/system/$service.service"
systemctl daemon-reload
systemctl reset-failed "$service" 2>/dev/null || true
rm -rf "/var/lib/$service"
[ -z "$ssd_path" ] || rm -rf "$ssd_path/$service"
echo "removed $service and its data"
if ! ls /etc/systemd/system/dragonfly-*.service >/dev/null 2>&1; then
  userdel dragonfly 2>/dev/null || true
  echo "no dragonfly services left: removed the dragonfly user"
fi
""" + PRUNE_BINARIES


# Prints "port unit needs-password" per running dragonfly process.
DISCOVER_SCRIPT = r"""
set -uo pipefail
for p in /proc/[0-9]*; do
  exe=$(readlink "$p/exe" 2>/dev/null) || continue
  case ${exe##*/} in dragonfly*) ;; *) continue ;; esac
  args=$(tr '\0' ' ' < "$p/cmdline")
  port=$(sed -nE 's/.*--port[= ]([0-9]+).*/\1/p' <<<"$args")
  unit=$(sed -nE 's#.*/([^/]+\.(service|scope))$#\1#p' "$p/cgroup" | head -1)
  auth=no
  [[ $args == *--requirepass* ]] && auth=yes
  echo "${port:-6379} ${unit:--} $auth"
done
"""


# Keeps the newest $2 saves in $1; removes older sets.
PRUNE_SNAPSHOTS = r"""
cd "$1" || exit 1
ls -t -- *-summary.dfs 2>/dev/null | tail -n +$(($2 + 1)) | while read -r summary; do
  save=${summary%-summary.dfs}
  rm -f -- "$save"-[0-9]*.dfs "$summary"
  echo "removed $save"
done
"""


def latest_version():
    with urllib.request.urlopen(f"{RELEASES_URL}/latest", timeout=10) as r:
        return r.geturl().rsplit("/", 1)[1]


def ssh_command(node, remote_cmd):
    key = node.get("ssh_key")
    # IdentitiesOnly stops agent keys being tried first and using up the server's MaxAuthTries
    identity = ["-i", key, "-o", "IdentitiesOnly=yes"] if key else []
    return ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", *identity, node["ssh_target"], remote_cmd]


def script_command(node, *args):
    """Runs the bash script fed on stdin as root on the node's VM."""
    quoted = " ".join(shlex.quote(str(a)) for a in args)
    return ssh_command(node, f"sudo -n bash -s -- {quoted}")


def install_command(node, startup_flags):
    return script_command(node, node["version"], node["port"], " ".join([*startup_flags, node["flags"]]).strip(),
                          node.get("ssd_path", ""), node.get("bgsave_path", ""))


def uninstall_command(node):
    return script_command(node, node["port"], node.get("ssd_path", ""))


def stop_command(node):
    return ssh_command(node, f"sudo -n systemctl stop dragonfly-{int(node['port'])}")


DIAGNOSE_PROPERTIES = "LoadState,ActiveState,SubState,Result,ExecMainStatus,ExecMainExitTimestamp"


def diagnose_command(node):
    """Prints systemd state, a --- line, then the journal tail."""
    service = f"dragonfly-{int(node['port'])}"
    # TZ=UTC for parseable timestamps; journal errors join the output
    return ssh_command(node, f"TZ=UTC systemctl show {service} -p {DIAGNOSE_PROPERTIES}; echo ---; "
                             f"sudo -n journalctl -u {service} -n 20 --no-pager 2>&1; true")
