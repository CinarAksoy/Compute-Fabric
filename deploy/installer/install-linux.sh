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
for name in controller worker fabric fabric-mcp fabric-dashboard fabric-bench watchdog service_demo uninstall-linux.sh; do
  if [ -f "$BUNDLE_DIR/$name" ]; then
    cp "$BUNDLE_DIR/$name" "$INSTALL_DIR/$name"
    chmod 0755 "$INSTALL_DIR/$name"
    printf '%s\n' "$name" >> "$MANIFEST"
    count=$((count + 1))
  fi
done

echo "Installed $count files to $INSTALL_DIR"
echo "Platform note: Linux ARM64/AMD64 supports Controller, CLI, MCP, Dashboard, and private Docker services (service-demo)."
echo "Native host job execution (runner_other.go) remains blocked pending a cgroup/process-group supervisor."
echo "Next steps:"
echo "  1. Client setup:    \"$INSTALL_DIR/fabric\" init client"
echo "  2. Uninstall:       \"$INSTALL_DIR/uninstall-linux.sh\" --install-dir \"$INSTALL_DIR\" --state-dir \"$STATE_DIR\""
