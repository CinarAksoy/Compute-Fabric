param(
    [string]$Version = "0.5.0-beta.1",
    [string]$OutDir = "",
    [switch]$RebuildDashboard,
    [switch]$AllowDirty
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
if ([string]::IsNullOrWhiteSpace($OutDir)) {
    $OutDir = Join-Path $RepoRoot "dist\release"
}
$OutDir = [System.IO.Path]::GetFullPath($OutDir)

$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)

function Assert-Command([string]$Name) {
    if (-not (Get-Command $Name -ErrorAction SilentlyContinue)) {
        throw "Required tool '$Name' not found in PATH."
    }
}

function Get-LowerSha256([string]$Path) {
    return (Get-FileHash -Path $Path -Algorithm SHA256).Hash.ToLowerInvariant()
}

function Write-Utf8NoBom([string]$Path, [string]$Content) {
    [System.IO.File]::WriteAllText($Path, $Content, $Utf8NoBom)
}

function Invoke-GoBuild(
    [string]$TargetOS,
    [string]$TargetArch,
    [string]$Pkg,
    [string]$OutFile,
    [string]$ExtraLdflags = ""
) {
    $prevOS = $env:GOOS
    $prevArch = $env:GOARCH
    $prevCGO = $env:CGO_ENABLED
    try {
        $env:GOOS = $TargetOS
        $env:GOARCH = $TargetArch
        $env:CGO_ENABLED = "0"
        $ld = "-s -w -X github.com/CinarAksoy/Compute-Fabric/internal/buildinfo.Version=$Version -X github.com/CinarAksoy/Compute-Fabric/internal/buildinfo.Commit=$Commit -X github.com/CinarAksoy/Compute-Fabric/internal/buildinfo.Date=$BuildDate"
        if (-not [string]::IsNullOrWhiteSpace($ExtraLdflags)) {
            $ld = "$ld $ExtraLdflags"
        }
        $outParent = Split-Path -Parent $OutFile
        if (-not (Test-Path $outParent)) {
            New-Item -ItemType Directory -Force -Path $outParent | Out-Null
        }
        & go build -trimpath -buildvcs=true -ldflags $ld -o $OutFile $Pkg
        if ($LASTEXITCODE -ne 0) {
            throw "go build failed for $TargetOS/$TargetArch $Pkg"
        }
    } finally {
        if ($null -eq $prevOS) { Remove-Item Env:GOOS -ErrorAction SilentlyContinue } else { $env:GOOS = $prevOS }
        if ($null -eq $prevArch) { Remove-Item Env:GOARCH -ErrorAction SilentlyContinue } else { $env:GOARCH = $prevArch }
        if ($null -eq $prevCGO) { Remove-Item Env:CGO_ENABLED -ErrorAction SilentlyContinue } else { $env:CGO_ENABLED = $prevCGO }
    }
}

Assert-Command "go"
Assert-Command "git"
Assert-Command "tar"

Push-Location $RepoRoot
try {
    $dirty = (& git status --porcelain)
    if ($LASTEXITCODE -ne 0) {
        throw "git status failed"
    }
    $isDirty = -not [string]::IsNullOrWhiteSpace(($dirty -join ""))
    if ($isDirty -and -not $AllowDirty) {
        throw "Working tree is dirty. Commit changes first or pass -AllowDirty for a dry run."
    }

    $Commit = (& git rev-parse HEAD).Trim()
    $ShortCommit = (& git rev-parse --short=7 HEAD).Trim()
    if ($isDirty) {
        $Commit = "$Commit-dirty"
    }
    $BuildDate = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
    $GoVersion = (& go version).Trim()
    $NodeVersion = "unavailable"
    if (Get-Command "node" -ErrorAction SilentlyContinue) {
        $NodeVersion = (& node --version).Trim()
    }

    $EmbedIndex = Join-Path $RepoRoot "internal\dashboard\dist\index.html"
    if ($RebuildDashboard) {
        Assert-Command "npm"
        Push-Location (Join-Path $RepoRoot "apps\dashboard")
        try {
            & npm run build
            if ($LASTEXITCODE -ne 0) { throw "apps/dashboard build failed" }
        } finally {
            Pop-Location
        }
        $dst = Join-Path $RepoRoot "internal\dashboard\dist"
        if (Test-Path $dst) { Remove-Item -Recurse -Force $dst }
        New-Item -ItemType Directory -Force -Path $dst | Out-Null
        Copy-Item -Recurse -Force (Join-Path $RepoRoot "apps\dashboard\dist\*") $dst
    }
    if (-not (Test-Path $EmbedIndex)) {
        throw "Missing embedded dashboard SPA at $EmbedIndex. Build apps/dashboard first."
    }

    $StageRoot = Join-Path ([System.IO.Path]::GetTempPath()) ("fabric-release-" + [System.Guid]::NewGuid().ToString("N"))
    New-Item -ItemType Directory -Force -Path $StageRoot | Out-Null
    New-Item -ItemType Directory -Force -Path $OutDir | Out-Null

    $ArchiveRecords = New-Object System.Collections.Generic.List[object]
    $BinaryRecords = New-Object System.Collections.Generic.List[object]

    function Record-Binary([string]$BundleName, [string]$TargetOS, [string]$TargetArch, [string]$FilePath) {
        $item = Get-Item $FilePath
        $BinaryRecords.Add([ordered]@{
            bundle = $BundleName
            os     = $TargetOS
            arch   = $TargetArch
            name   = $item.Name
            size   = $item.Length
            sha256 = (Get-LowerSha256 $item.FullName)
        })
    }

    try {
        Write-Host "Building Compute Fabric $Version from $ShortCommit ($BuildDate)..."

        # 1. Windows AMD64 bundle
        $winBundle = "compute-fabric-$Version-windows-amd64"
        $winDir = Join-Path $StageRoot $winBundle
        New-Item -ItemType Directory -Force -Path $winDir | Out-Null
        $winSpecs = @(
            @{ Pkg = "./cmd/controller";       Out = "controller.exe";       Ld = "" },
            @{ Pkg = "./cmd/fabric";           Out = "fabric.exe";           Ld = "" },
            @{ Pkg = "./cmd/worker";           Out = "worker.exe";           Ld = "" },
            @{ Pkg = "./cmd/fabric-mcp";       Out = "fabric-mcp.exe";       Ld = "" },
            @{ Pkg = "./cmd/fabric-dashboard"; Out = "fabric-dashboard.exe"; Ld = "" },
            @{ Pkg = "./cmd/fabric-tray";      Out = "fabric-tray.exe";      Ld = "-H=windowsgui" },
            @{ Pkg = "./cmd/fabric-bench";     Out = "fabric-bench.exe";     Ld = "" },
            @{ Pkg = "./cmd/sum";              Out = "sum.exe";              Ld = "" },
            @{ Pkg = "./cmd/batch";            Out = "batch.exe";            Ld = "" },
            @{ Pkg = "./cmd/inventory";        Out = "inventory.exe";        Ld = "" }
        )
        foreach ($s in $winSpecs) {
            $dst = Join-Path $winDir $s.Out
            Invoke-GoBuild "windows" "amd64" $s.Pkg $dst $s.Ld
            Record-Binary $winBundle "windows" "amd64" $dst
        }
        $winWatchdog = Join-Path $winDir "watchdog"
        Invoke-GoBuild "linux" "amd64" "./cmd/watchdog" $winWatchdog ""
        Record-Binary $winBundle "linux" "amd64" $winWatchdog
        Copy-Item (Join-Path $RepoRoot "deploy\installer\install-windows.ps1") (Join-Path $winDir "install-windows.ps1") -Force
        Copy-Item (Join-Path $RepoRoot "deploy\installer\uninstall-windows.ps1") (Join-Path $winDir "uninstall-windows.ps1") -Force

        $winZip = Join-Path $OutDir "$winBundle.zip"
        if (Test-Path $winZip) { Remove-Item -Force $winZip }
        Compress-Archive -Path (Join-Path $winDir "*") -DestinationPath $winZip -CompressionLevel Optimal
        $ArchiveRecords.Add([ordered]@{
            file   = (Split-Path -Leaf $winZip)
            os     = "windows"
            arch   = "amd64"
            role   = "controller-client-full-worker-tray"
            size   = (Get-Item $winZip).Length
            sha256 = (Get-LowerSha256 $winZip)
        })

        # 2. Linux ARM64 & AMD64 bundles
        foreach ($arch in @("arm64", "amd64")) {
            $linBundle = "compute-fabric-$Version-linux-$arch"
            $linDir = Join-Path $StageRoot $linBundle
            New-Item -ItemType Directory -Force -Path $linDir | Out-Null
            $linSpecs = @(
                @{ Pkg = "./cmd/controller";       Out = "controller" },
                @{ Pkg = "./cmd/worker";           Out = "worker" },
                @{ Pkg = "./cmd/fabric";           Out = "fabric" },
                @{ Pkg = "./cmd/fabric-mcp";       Out = "fabric-mcp" },
                @{ Pkg = "./cmd/fabric-dashboard"; Out = "fabric-dashboard" },
                @{ Pkg = "./cmd/fabric-bench";     Out = "fabric-bench" },
                @{ Pkg = "./cmd/sum";              Out = "sum" },
                @{ Pkg = "./cmd/batch";            Out = "batch" },
                @{ Pkg = "./cmd/inventory";        Out = "inventory" },
                @{ Pkg = "./cmd/watchdog";         Out = "watchdog" },
                @{ Pkg = "./cmd/service_demo";     Out = "service_demo" }
            )
            foreach ($s in $linSpecs) {
                $dst = Join-Path $linDir $s.Out
                Invoke-GoBuild "linux" $arch $s.Pkg $dst ""
                Record-Binary $linBundle "linux" $arch $dst
            }
            Copy-Item (Join-Path $RepoRoot "deploy\installer\install-linux.sh") (Join-Path $linDir "install-linux.sh") -Force
            Copy-Item (Join-Path $RepoRoot "deploy\installer\uninstall-linux.sh") (Join-Path $linDir "uninstall-linux.sh") -Force

            $linTar = Join-Path $OutDir "$linBundle.tar.gz"
            if (Test-Path $linTar) { Remove-Item -Force $linTar }
            & tar -czf $linTar -C $StageRoot $linBundle
            if ($LASTEXITCODE -ne 0) { throw "tar failed for $linBundle" }
            $ArchiveRecords.Add([ordered]@{
                file   = (Split-Path -Leaf $linTar)
                os     = "linux"
                arch   = $arch
                role   = "controller-client-full-worker"
                size   = (Get-Item $linTar).Length
                sha256 = (Get-LowerSha256 $linTar)
            })
        }

        # 3. macOS ARM64 & AMD64 client bundles
        $macNote = @"
Compute Fabric $Version macOS Client Bundle
===========================================

Included (CGO_ENABLED=0 cross-compiled from $Commit):
  - fabric            (CLI client + guided 'fabric init client')
  - fabric-mcp        (local stdio MCP server)
  - fabric-dashboard  (loopback-only Owner Web Dashboard BFF + embedded SPA)

State directory: ~/Library/Application Support/ComputeFabric/

Honest compatibility status:
  - Hardware smoke testing on a physical Mac remains OPEN until executed.
  - macOS Worker binary is intentionally omitted: native job execution is
    blocked pending a launchd/process-group supervisor, IOHIDSystem idle probe,
    and container runtime validation (see docs/quickstart.md).
"@
        foreach ($arch in @("arm64", "amd64")) {
            $macBundle = "compute-fabric-$Version-darwin-$arch"
            $macDir = Join-Path $StageRoot $macBundle
            New-Item -ItemType Directory -Force -Path $macDir | Out-Null
            $macSpecs = @(
                @{ Pkg = "./cmd/fabric";           Out = "fabric" },
                @{ Pkg = "./cmd/fabric-mcp";       Out = "fabric-mcp" },
                @{ Pkg = "./cmd/fabric-dashboard"; Out = "fabric-dashboard" }
            )
            foreach ($s in $macSpecs) {
                $dst = Join-Path $macDir $s.Out
                Invoke-GoBuild "darwin" $arch $s.Pkg $dst ""
                Record-Binary $macBundle "darwin" $arch $dst
            }
            Write-Utf8NoBom (Join-Path $macDir "README-MACOS.txt") ($macNote -replace "`r`n", "`n")

            $macTar = Join-Path $OutDir "$macBundle.tar.gz"
            if (Test-Path $macTar) { Remove-Item -Force $macTar }
            & tar -czf $macTar -C $StageRoot $macBundle
            if ($LASTEXITCODE -ne 0) { throw "tar failed for $macBundle" }
            $ArchiveRecords.Add([ordered]@{
                file   = (Split-Path -Leaf $macTar)
                os     = "darwin"
                arch   = $arch
                role   = "client-mcp-dashboard-only"
                size   = (Get-Item $macTar).Length
                sha256 = (Get-LowerSha256 $macTar)
            })
        }

        # Deterministic SHA256SUMS.txt (sorted by filename, LF, no BOM)
        $sortedArchives = $ArchiveRecords | Sort-Object { $_.file }
        $sumLines = $sortedArchives | ForEach-Object { "$($_.sha256)  $($_.file)" }
        $sumsPath = Join-Path $OutDir "SHA256SUMS.txt"
        Write-Utf8NoBom $sumsPath (($sumLines -join "`n") + "`n")

        # release-manifest.json
        $manifest = [ordered]@{
            schema_version = 1
            version        = $Version
            git_commit     = $Commit
            git_dirty      = $isDirty
            build_date     = $BuildDate
            go_version     = $GoVersion
            node_version   = $NodeVersion
            cgo_enabled    = $false
            build_flags    = @("-trimpath", "-buildvcs=true")
            archives       = $sortedArchives
            binaries       = $BinaryRecords
        }
        $manifestPath = Join-Path $OutDir "release-manifest.json"
        Write-Utf8NoBom $manifestPath (($manifest | ConvertTo-Json -Depth 6) + "`n")

        # Self-verify SHA256SUMS.txt immediately.
        foreach ($line in (Get-Content $sumsPath)) {
            if ([string]::IsNullOrWhiteSpace($line)) { continue }
            $parts = $line -split "  ", 2
            $expected = $parts[0]
            $fname = $parts[1]
            $actual = Get-LowerSha256 (Join-Path $OutDir $fname)
            if ($actual -ne $expected) {
                throw "Checksum mismatch for ${fname}: expected=$expected actual=$actual"
            }
        }
        Write-Host "Release bundles verified successfully in: $OutDir"
        Write-Host "SHA256SUMS.txt:"
        Get-Content $sumsPath | ForEach-Object { Write-Host "  $_" }
    } finally {
        if (Test-Path $StageRoot) {
            Remove-Item -Recurse -Force $StageRoot -ErrorAction SilentlyContinue
        }
    }
} finally {
    Pop-Location
}
