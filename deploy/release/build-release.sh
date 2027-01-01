#!/usr/bin/env bash
set -euo pipefail

VERSION="0.5.0-beta.1"
OUT_DIR=""
ALLOW_DIRTY=0
REBUILD_DASHBOARD=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --version) VERSION="$2"; shift 2 ;;
    --out-dir) OUT_DIR="$2"; shift 2 ;;
    --allow-dirty) ALLOW_DIRTY=1; shift ;;
    --rebuild-dashboard) REBUILD_DASHBOARD=1; shift ;;
    *) echo "usage: $0 [--version VER] [--out-dir DIR] [--rebuild-dashboard] [--allow-dirty]" >&2; exit 2 ;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
if [[ -z "$OUT_DIR" ]]; then
  OUT_DIR="$REPO_ROOT/dist/release"
fi
mkdir -p "$OUT_DIR"
OUT_DIR="$(cd "$OUT_DIR" && pwd)"

command -v go >/dev/null 2>&1 || { echo "go not found" >&2; exit 1; }
command -v git >/dev/null 2>&1 || { echo "git not found" >&2; exit 1; }
command -v tar >/dev/null 2>&1 || { echo "tar not found" >&2; exit 1; }
command -v zip >/dev/null 2>&1 || { echo "zip not found" >&2; exit 1; }
command -v sha256sum >/dev/null 2>&1 || { echo "sha256sum not found" >&2; exit 1; }

cd "$REPO_ROOT"
DIRTY_STATUS="$(git status --porcelain)"
GIT_DIRTY=false
if [[ -n "$DIRTY_STATUS" ]]; then
  GIT_DIRTY=true
  if [[ "$ALLOW_DIRTY" -ne 1 ]]; then
    echo "Working tree is dirty. Commit changes first or pass --allow-dirty." >&2
    exit 1
  fi
fi

COMMIT="$(git rev-parse HEAD)"
if [[ "$GIT_DIRTY" == "true" ]]; then
  COMMIT="${COMMIT}-dirty"
fi
BUILD_DATE="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
GO_VERSION="$(go version)"
NODE_VERSION="unavailable"
if command -v node >/dev/null 2>&1; then
  NODE_VERSION="$(node --version)"
fi

if [[ "$REBUILD_DASHBOARD" -eq 1 ]]; then
  (cd "$REPO_ROOT/apps/dashboard" && npm run build)
  rm -rf "$REPO_ROOT/internal/dashboard/dist"
  mkdir -p "$REPO_ROOT/internal/dashboard/dist"
  cp -R "$REPO_ROOT/apps/dashboard/dist/." "$REPO_ROOT/internal/dashboard/dist/"
fi
test -f "$REPO_ROOT/internal/dashboard/dist/index.html" || { echo "Missing internal/dashboard/dist/index.html" >&2; exit 1; }

STAGE_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/fabric-release-XXXXXX")"
trap 'rm -rf "$STAGE_ROOT"' EXIT

BASE_LD="-s -w -X github.com/CinarAksoy/Compute-Fabric/internal/buildinfo.Version=${VERSION} -X github.com/CinarAksoy/Compute-Fabric/internal/buildinfo.Commit=${COMMIT} -X github.com/CinarAksoy/Compute-Fabric/internal/buildinfo.Date=${BUILD_DATE}"

go_build() {
  local goos="$1" goarch="$2" pkg="$3" out="$4" extra="${5:-}"
  local ld="$BASE_LD"
  if [[ -n "$extra" ]]; then
    ld="$ld $extra"
  fi
  mkdir -p "$(dirname "$out")"
  GOOS="$goos" GOARCH="$goarch" CGO_ENABLED=0 go build -trimpath -buildvcs=true -ldflags "$ld" -o "$out" "$pkg"
}

# 1. Windows AMD64
WIN_BUNDLE="compute-fabric-${VERSION}-windows-amd64"
WIN_DIR="$STAGE_ROOT/$WIN_BUNDLE"
go_build windows amd64 ./cmd/controller "$WIN_DIR/controller.exe"
go_build windows amd64 ./cmd/fabric "$WIN_DIR/fabric.exe"
go_build windows amd64 ./cmd/worker "$WIN_DIR/worker.exe"
go_build windows amd64 ./cmd/fabric-mcp "$WIN_DIR/fabric-mcp.exe"
go_build windows amd64 ./cmd/fabric-dashboard "$WIN_DIR/fabric-dashboard.exe"
go_build windows amd64 ./cmd/fabric-tray "$WIN_DIR/fabric-tray.exe" "-H=windowsgui"
go_build windows amd64 ./cmd/fabric-bench "$WIN_DIR/fabric-bench.exe"
go_build windows amd64 ./cmd/sum "$WIN_DIR/sum.exe"
go_build windows amd64 ./cmd/batch "$WIN_DIR/batch.exe"
go_build windows amd64 ./cmd/inventory "$WIN_DIR/inventory.exe"
go_build linux amd64 ./cmd/watchdog "$WIN_DIR/watchdog"
cp "$REPO_ROOT/deploy/installer/install-windows.ps1" "$WIN_DIR/install-windows.ps1"
cp "$REPO_ROOT/deploy/installer/uninstall-windows.ps1" "$WIN_DIR/uninstall-windows.ps1"
rm -f "$OUT_DIR/${WIN_BUNDLE}.zip"
(cd "$WIN_DIR" && zip -q -r "$OUT_DIR/${WIN_BUNDLE}.zip" .)

# 2. Linux ARM64 & AMD64
for arch in arm64 amd64; do
  LIN_BUNDLE="compute-fabric-${VERSION}-linux-${arch}"
  LIN_DIR="$STAGE_ROOT/$LIN_BUNDLE"
  for bin in controller worker fabric fabric-mcp fabric-dashboard fabric-bench sum batch inventory watchdog service_demo; do
    go_build linux "$arch" "./cmd/${bin}" "$LIN_DIR/${bin}"
  done
  cp "$REPO_ROOT/deploy/installer/install-linux.sh" "$LIN_DIR/install-linux.sh"
  cp "$REPO_ROOT/deploy/installer/uninstall-linux.sh" "$LIN_DIR/uninstall-linux.sh"
  chmod +x "$LIN_DIR/install-linux.sh" "$LIN_DIR/uninstall-linux.sh"
  tar -czf "$OUT_DIR/${LIN_BUNDLE}.tar.gz" -C "$STAGE_ROOT" "$LIN_BUNDLE"
done

# 3. macOS ARM64 & AMD64 client bundles
for arch in arm64 amd64; do
  MAC_BUNDLE="compute-fabric-${VERSION}-darwin-${arch}"
  MAC_DIR="$STAGE_ROOT/$MAC_BUNDLE"
  for bin in fabric fabric-mcp fabric-dashboard; do
    go_build darwin "$arch" "./cmd/${bin}" "$MAC_DIR/${bin}"
  done
  cat >"$MAC_DIR/README-MACOS.txt" <<EOF
Compute Fabric ${VERSION} macOS Client Bundle
Included: fabric, fabric-mcp, fabric-dashboard (CGO_ENABLED=0 cross-compiled from ${COMMIT})
State directory: ~/Library/Application Support/ComputeFabric/
Status: hardware smoke testing on a physical Mac remains OPEN; macOS Worker is omitted (prototype blocked pending launchd/IOHIDSystem supervisor).
EOF
  tar -czf "$OUT_DIR/${MAC_BUNDLE}.tar.gz" -C "$STAGE_ROOT" "$MAC_BUNDLE"
done

# Deterministic SHA256SUMS.txt + verification
(
  cd "$OUT_DIR"
  LC_ALL=C sha256sum \
    "compute-fabric-${VERSION}-darwin-amd64.tar.gz" \
    "compute-fabric-${VERSION}-darwin-arm64.tar.gz" \
    "compute-fabric-${VERSION}-linux-amd64.tar.gz" \
    "compute-fabric-${VERSION}-linux-arm64.tar.gz" \
    "compute-fabric-${VERSION}-windows-amd64.zip" > SHA256SUMS.txt
  sha256sum -c SHA256SUMS.txt
)

# Minimal release-manifest.json
python3 - "$OUT_DIR" "$VERSION" "$COMMIT" "$GIT_DIRTY" "$BUILD_DATE" "$GO_VERSION" "$NODE_VERSION" <<'PY'
import hashlib, json, sys
from pathlib import Path

out_dir = Path(sys.argv[1])
version, commit, dirty, build_date, go_ver, node_ver = sys.argv[2:8]
archives = []
for line in (out_dir / "SHA256SUMS.txt").read_text(encoding="utf-8").splitlines():
    digest, fname = line.split("  ", 1)
    p = out_dir / fname
    role = "controller-client-full-worker-tray"
    if "-linux-" in fname:
        role = "controller-client-full-worker"
    elif "-darwin-" in fname:
        role = "client-mcp-dashboard-only"
    archives.append({"file": fname, "role": role, "size": p.stat().st_size, "sha256": digest})
manifest = {
    "schema_version": 1,
    "version": version,
    "git_commit": commit,
    "git_dirty": dirty == "true",
    "build_date": build_date,
    "go_version": go_ver,
    "node_version": node_ver,
    "cgo_enabled": False,
    "build_flags": ["-trimpath", "-buildvcs=true"],
    "archives": archives,
}
(out_dir / "release-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
PY
echo "Release bundles verified in $OUT_DIR"
