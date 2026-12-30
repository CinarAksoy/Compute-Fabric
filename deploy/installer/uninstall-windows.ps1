param(
    [string]$InstallDir = "",
    [string]$StateDir = "",
    [switch]$RemoveFromPath,
    [switch]$PurgeData,
    [switch]$Force
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if ([string]::IsNullOrWhiteSpace($InstallDir)) { $InstallDir = Join-Path $env:LOCALAPPDATA "ComputeFabric\bin" }
$InstallDir = [System.IO.Path]::GetFullPath($InstallDir)

$manifestPath = Join-Path $InstallDir "install-manifest.json"
$manifest = $null
if (Test-Path $manifestPath) {
    $manifest = Get-Content -Raw $manifestPath | ConvertFrom-Json
    if ([string]::IsNullOrWhiteSpace($StateDir) -and $manifest.state_dir) {
        $StateDir = [string]$manifest.state_dir
    }
}
if ([string]::IsNullOrWhiteSpace($StateDir)) {
    $StateDir = Join-Path $env:LOCALAPPDATA "ComputeFabric\worker"
}
$StateDir = [System.IO.Path]::GetFullPath($StateDir)

# 1. Request clean offline Worker emergency stop before removing binaries.
$workerExe = Join-Path $InstallDir "worker.exe"
if ((Test-Path $workerExe) -and (Test-Path $StateDir)) {
    $prevWS = $env:FABRIC_WORKER_STATE
    try {
        $env:FABRIC_WORKER_STATE = $StateDir
        & $workerExe stop | Out-Host
    } catch {
        Write-Warning "worker stop returned an error (continuing uninstall): $_"
    } finally {
        if ($null -eq $prevWS) { Remove-Item Env:FABRIC_WORKER_STATE -ErrorAction SilentlyContinue } else { $env:FABRIC_WORKER_STATE = $prevWS }
    }
}

# 2. Stop ONLY processes whose executable lives inside InstallDir.
$normalizedInstall = $InstallDir.TrimEnd("\") + "\"
foreach ($procName in @("fabric-tray", "fabric-dashboard", "worker")) {
    Get-Process -Name $procName -ErrorAction SilentlyContinue | ForEach-Object {
        try {
            $exePath = $_.Path
            if (-not [string]::IsNullOrWhiteSpace($exePath) -and $exePath.StartsWith($normalizedInstall, [System.StringComparison]::OrdinalIgnoreCase)) {
                Stop-Process -Id $_.Id -Force -ErrorAction SilentlyContinue
                Start-Sleep -Milliseconds 150
            }
        } catch {
            # Ignore inaccessible or already-exited processes.
        }
    }
}

# 3. Remove ONLY shortcuts and HKCU Run entries recorded by install-manifest.json.
if ($null -ne $manifest) {
    if ($manifest.PSObject.Properties["shortcuts"]) {
        foreach ($lnk in @($manifest.shortcuts)) {
            if (-not [string]::IsNullOrWhiteSpace($lnk) -and (Test-Path $lnk)) {
                Remove-Item -Force $lnk
            }
        }
    }
    if ($manifest.PSObject.Properties["shortcut_folder"] -and -not [string]::IsNullOrWhiteSpace($manifest.shortcut_folder)) {
        $folder = [string]$manifest.shortcut_folder
        if ((Test-Path $folder) -and ((Get-ChildItem -Force $folder | Measure-Object).Count -eq 0)) {
            Remove-Item -Force $folder
        }
    }
    if ($manifest.PSObject.Properties["hkcu_run_values"]) {
        $runKeyPath = "HKCU:\Software\Microsoft\Windows\CurrentVersion\Run"
        if (Test-Path $runKeyPath) {
            foreach ($valName in @($manifest.hkcu_run_values)) {
                if (-not [string]::IsNullOrWhiteSpace($valName)) {
                    Remove-ItemProperty -Path $runKeyPath -Name $valName -ErrorAction SilentlyContinue
                }
            }
        }
    }
}

# 4. Remove from User PATH if requested or originally added by installer.
$shouldRemovePath = $RemoveFromPath -or ($null -ne $manifest -and $manifest.PSObject.Properties["added_to_user_path"] -and [bool]$manifest.added_to_user_path)
if ($shouldRemovePath) {
    $userPath = [Environment]::GetEnvironmentVariable("Path", "User")
    if (-not [string]::IsNullOrWhiteSpace($userPath)) {
        $filtered = @($userPath -split ";" | Where-Object { $_ -ne "" -and ($_ -ine $InstallDir) })
        [Environment]::SetEnvironmentVariable("Path", ($filtered -join ";"), "User")
    }
}

# 5. Delete ONLY files listed in install-manifest.json (preserving unrelated user files!).
$removedCount = 0
if ($null -ne $manifest -and $manifest.PSObject.Properties["files"]) {
    foreach ($rel in @($manifest.files)) {
        if ([string]::IsNullOrWhiteSpace($rel) -or $rel.Contains("..") -or $rel.Contains("\") -or $rel.Contains("/")) {
            continue
        }
        $target = Join-Path $InstallDir $rel
        if (Test-Path $target) {
            Remove-Item -Force $target
            $removedCount++
        }
    }
    if (Test-Path $manifestPath) {
        Remove-Item -Force $manifestPath
    }
} else {
    Write-Warning "No install-manifest.json found in $InstallDir; skipping file deletion to preserve unrelated user files."
}

# Remove InstallDir ONLY if completely empty.
if ((Test-Path $InstallDir) -and ((Get-ChildItem -Force $InstallDir | Measure-Object).Count -eq 0)) {
    Remove-Item -Force $InstallDir
}

# 6. Optionally remove identity/state directories ONLY with explicit confirmation.
if ($PurgeData) {
    $targets = @()
    if (Test-Path $StateDir) { $targets += $StateDir }
    if ($null -ne $manifest -and $manifest.PSObject.Properties["demo_dir"] -and -not [string]::IsNullOrWhiteSpace($manifest.demo_dir) -and (Test-Path $manifest.demo_dir)) {
        $targets += [string]$manifest.demo_dir
    }
    $cliDir = Join-Path $env:LOCALAPPDATA "ComputeFabric\cli"
    if (-not $Force -and $targets.Count -gt 0) {
        Write-Host "WARNING: This permanently deletes Worker state/identity in:"
        $targets | ForEach-Object { Write-Host "  $_" }
        $confirm = Read-Host "Type DELETE to confirm"
        if ($confirm -ne "DELETE") {
            Write-Host "Aborted data purge; binaries removed ($removedCount files)."
            exit 0
        }
    }
    foreach ($t in $targets) {
        if (Test-Path $t) {
            Remove-Item -Recurse -Force $t
        }
    }
    Write-Host "Purged configured Worker/demo directories (CLI profile at '$cliDir' preserved unless removed manually)."
}

Write-Host "Uninstall complete: removed $removedCount installed files (unrelated user files preserved)."
