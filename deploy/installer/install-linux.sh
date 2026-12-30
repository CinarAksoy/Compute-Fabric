#!/bin/sh
set -eu

BUNDLE_DIR="$(cd "$(dirname "$0")" && pwd)"
INSTALL_DIR="${XDG_DATA_HOME:-$HOME/.local/share}/ComputeFabric/bin"
STATE_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/ComputeFabric/worker"

while [ $# -gt 0 ]; do
  case "$1" in
    --bundle-dir) BUNDLE_DIR="$2"; shift 2 ;;
    --install-dir) INSTALL_DIR="$2"; shift 2 ;;
    --state-dir) STATE_DIR="$2"; shift 2 ;;
    *) echo "usage: $0 [--bundle-dir DIR] [--install-dir DIR] [--state-dir DIR]" >&2; exit 2 ;;
  esac
done

case "$INSTALL_DIR" in
  /*) ;;
  *) echo "error: --install-dir must be an absolute path" >&2; exit 2 ;;
esac

check="$INSTALL_DIR"
while [ -n "$check" ] && [ "$check" != "/" ]; do
  if [ -e "$check/.git" ]; then
    echo "error: refusing to install inside a Git repository: $INSTALL_DIR" >&2
    exit 1
  fi
  check="$(dirname "$check")"
done

if [ "$(id -u)" -eq 0 ]; then
  echo "warning: running as root; standard non-root user installation is recommended." >&2
fi

mkdir -p "$INSTALL_DIR" "$STATE_DIR"
chmod 0700 "$STATE_DIR"

MANIFEST="$INSTALL_DIR/install-manifest.txt"
: > "$MANIFEST"
count=0
for name in controller worker fabric fabric-mcp fabric-dashboard fabric-bench sum batch inventory watchdog service_demo uninstall-linux.sh; do
  if [ -f "$BUNDLE_DIR/$name" ]; then
    cp "$BUNDLE_DIR/$name" "$INSTALL_DIR/$name"
    chmod 0755 "$INSTALL_DIR/$name"
    printf '%s\n' "$name" >> "$MANIFEST"
    count=$((count + 1))
  fi
done

echo "Installed $count files to $INSTALL_DIR"
echo "Platform note: Linux ARM64/AMD64 supports Controller, CLI, MCP, Dashboard, native host jobs (sum, batch, inventory), DOCKER_LINUX go-test, and private Docker services (service-demo)."
echo "Linux Worker setup:"
echo "  - Run as a non-root user; set FABRIC_IDLE_ONLY=false for dedicated headless servers (FABRIC_IDLE_ONLY=true fails closed without a desktop idle probe)."
echo "  - Set FABRIC_SUM_EXECUTABLE, FABRIC_BATCH_EXECUTABLE, FABRIC_INVENTORY_EXECUTABLE, and FABRIC_DEMO_WORKSPACE to absolute paths."
echo "  - Optional colocated VPS caps: FABRIC_ALLOCATABLE_CPU=<1..64> and FABRIC_ALLOCATABLE_MEMORY_MIB=<1..1048576>."
echo "  - Optional DOCKER_LINUX go-test: FABRIC_GOTEST_IMAGE=<repo@sha256:...>, FABRIC_WATCHDOG_EXECUTABLE=$INSTALL_DIR/watchdog (optional FABRIC_GOTEST_ARCH=ARM64|AMD64)."
echo "  - Optional delegated cgroup v2 root: FABRIC_CGROUP_ROOT=/sys/fs/cgroup/... (falls back to pgid_only when unavailable)."
echo "Next steps:"
echo "  1. Client setup:    \"$INSTALL_DIR/fabric\" init client"
echo "  2. Uninstall:       \"$INSTALL_DIR/uninstall-linux.sh\" --install-dir \"$INSTALL_DIR\" --state-dir \"$STATE_DIR\""
