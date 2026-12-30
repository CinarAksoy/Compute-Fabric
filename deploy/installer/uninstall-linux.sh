#!/bin/sh
set -eu

INSTALL_DIR="${XDG_DATA_HOME:-$HOME/.local/share}/ComputeFabric/bin"
STATE_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/ComputeFabric/worker"
PURGE_DATA=0
FORCE=0

while [ $# -gt 0 ]; do
  case "$1" in
    --install-dir) INSTALL_DIR="$2"; shift 2 ;;
    --state-dir) STATE_DIR="$2"; shift 2 ;;
    --purge-data) PURGE_DATA=1; shift ;;
    --force) FORCE=1; shift ;;
    *) echo "usage: $0 [--install-dir DIR] [--state-dir DIR] [--purge-data] [--force]" >&2; exit 2 ;;
  esac
done

if [ -x "$INSTALL_DIR/worker" ] && [ -d "$STATE_DIR" ]; then
  FABRIC_WORKER_STATE="$STATE_DIR" "$INSTALL_DIR/worker" stop || true
fi

MANIFEST="$INSTALL_DIR/install-manifest.txt"
removed=0
if [ -f "$MANIFEST" ]; then
  while IFS= read -r rel; do
    case "$rel" in
      ""|*/*|*..*) continue ;;
    esac
    if [ -e "$INSTALL_DIR/$rel" ]; then
      rm -f "$INSTALL_DIR/$rel"
      removed=$((removed + 1))
    fi
  done < "$MANIFEST"
  rm -f "$MANIFEST"
else
  echo "warning: no install-manifest.txt in $INSTALL_DIR; preserving all files." >&2
fi

if [ -d "$INSTALL_DIR" ] && [ -z "$(ls -A "$INSTALL_DIR")" ]; then
  rmdir "$INSTALL_DIR"
fi

if [ "$PURGE_DATA" -eq 1 ] && [ -d "$STATE_DIR" ]; then
  if [ "$FORCE" -ne 1 ]; then
    printf "Type DELETE to permanently remove %s: " "$STATE_DIR"
    read -r confirm
    if [ "$confirm" != "DELETE" ]; then
      echo "Aborted data purge; removed $removed installed files."
      exit 0
    fi
  fi
  rm -rf "$STATE_DIR"
fi

echo "Uninstall complete: removed $removed installed files (unrelated user files preserved)."
