param(
    [string]$BundleDir = "",
    [string]$InstallDir = "",
    [string]$StateDir = "",
    [string]$DemoDir = "",
    [switch]$AddToPath,
    [switch]$CreateShortcuts,
    [switch]$EnableAutostart,
    [switch]$RunInit,
    [string]$ControllerUrl = "",
    [string]$GrpcAddress = "",
    [string]$CaPath = "",
    [string]$DeviceName = "",
    [ValidateSet("personal", "server")]
    [string]$Profile = "personal",
    [string]$IdleThreshold = "5m",
    [switch]$TokenStdin,
    [switch]$NoStart,
    [switch]$Yes
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$sw = [System.Diagnostics.Stopwatch]::StartNew()
if ([string]::IsNullOrWhiteSpace($BundleDir)) { $BundleDir = $PSScriptRoot }
if ([string]::IsNullOrWhiteSpace($InstallDir)) { $InstallDir = Join-Path $env:LOCALAPPDATA "ComputeFabric\bin" }
if ([string]::IsNullOrWhiteSpace($StateDir)) { $StateDir = Join-Path $env:LOCALAPPDATA "ComputeFabric\worker" }
if ([string]::IsNullOrWhiteSpace($DemoDir)) { $DemoDir = Join-Path $env:LOCALAPPDATA "ComputeFabric\demo" }

$InstallDir = [System.IO.Path]::GetFullPath($InstallDir)
$StateDir = [System.IO.Path]::GetFullPath($StateDir)
$DemoDir = [System.IO.Path]::GetFullPath($DemoDir)
$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)

function Assert-OutsideGitRepo([string]$PathToCheck) {
    $cur = $PathToCheck
    while (-not [string]::IsNullOrWhiteSpace($cur)) {
        if (Test-Path (Join-Path $cur ".git")) {
            throw "Refusing to install inside a Git repository: $PathToCheck"
        }
        $parent = Split-Path -Parent $cur
        if ($parent -eq $cur) { break }
        $cur = $parent
    }
}

Assert-OutsideGitRepo $InstallDir
Assert-OutsideGitRepo $StateDir

$ExpectedFiles = @(
    "fabric.exe",
    "worker.exe",
    "fabric-mcp.exe",
    "fabric-dashboard.exe",
    "fabric-tray.exe",
    "fabric-bench.exe",
    "sum.exe",
    "batch.exe",
    "inventory.exe",
    "gpu_demo.exe",
    "watchdog",
    "uninstall-windows.ps1"
)

foreach ($req in @("fabric.exe", "worker.exe", "sum.exe", "uninstall-windows.ps1")) {
    if (-not (Test-Path (Join-Path $BundleDir $req))) {
        throw "Bundle is missing required file: $req (looked in $BundleDir)"
    }
}

# Prerequisite report (standard user, zero elevation required).
$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole(
    [Security.Principal.WindowsBuiltInRole]::Administrator
)
Write-Host "=== Compute Fabric Windows Installer (Standard User) ==="
if ($isAdmin) {
    Write-Warning "Running elevated; Compute Fabric is designed for standard non-elevated per-user installation."
}
$osInfo = Get-CimInstance Win32_OperatingSystem -ErrorAction SilentlyContinue
$cpuInfo = (Get-CimInstance Win32_Processor -ErrorAction SilentlyContinue | Measure-Object -Property NumberOfLogicalProcessors -Sum).Sum
if ($osInfo) {
    $freeMB = [math]::Round($osInfo.FreePhysicalMemory / 1024)
    $totMB = [math]::Round($osInfo.TotalVisibleMemorySize / 1024)
    Write-Host "Host: $($osInfo.Caption) | CPUs: $cpuInfo | RAM: ${freeMB} MiB free / ${totMB} MiB total"
}
$hasDocker = [bool](Get-Command docker -ErrorAction SilentlyContinue)
$hasNvml = Test-Path (Join-Path $env:SystemRoot "System32\nvml.dll")
Write-Host "Optional Docker CLI present: $hasDocker | Optional NVIDIA nvml.dll present: $hasNvml"

New-Item -ItemType Directory -Force -Path $InstallDir, $StateDir, $DemoDir | Out-Null

# Copy only known bundle artifacts and record them in install-manifest.json.
$InstalledFiles = New-Object System.Collections.Generic.List[string]
foreach ($name in $ExpectedFiles) {
    $src = Join-Path $BundleDir $name
    if (Test-Path $src) {
        $dst = Join-Path $InstallDir $name
        Copy-Item -Path $src -Destination $dst -Force
        $InstalledFiles.Add($name)
    }
}

$CreatedShortcuts = New-Object System.Collections.Generic.List[string]
$ShortcutFolder = Join-Path $env:APPDATA "Microsoft\Windows\Start Menu\Programs\Compute Fabric"
if ($CreateShortcuts) {
    New-Item -ItemType Directory -Force -Path $ShortcutFolder | Out-Null
    $shell = New-Object -ComObject WScript.Shell
    $trayPath = Join-Path $InstallDir "fabric-tray.exe"
    if (Test-Path $trayPath) {
        $lnkPath = Join-Path $ShortcutFolder "Compute Fabric Tray.lnk"
        $lnk = $shell.CreateShortcut($lnkPath)
        $lnk.TargetPath = $trayPath
        $lnk.Arguments = "--state-dir `"$StateDir`" --dashboard-url `"http://127.0.0.1:18080`""
        $lnk.WorkingDirectory = $InstallDir
        $lnk.Description = "Compute Fabric local Worker tray controls"
        $lnk.Save()
        $CreatedShortcuts.Add($lnkPath)
    }
    $dashPath = Join-Path $InstallDir "fabric-dashboard.exe"
    if (Test-Path $dashPath) {
        $lnkPath = Join-Path $ShortcutFolder "Compute Fabric Dashboard.lnk"
        $lnk = $shell.CreateShortcut($lnkPath)
        $lnk.TargetPath = $dashPath
        $lnk.Arguments = "--listen 127.0.0.1:18080 --worker-state `"$StateDir`" --open"
        $lnk.WorkingDirectory = $InstallDir
        $lnk.Description = "Compute Fabric loopback-only Owner Web Dashboard"
        $lnk.Save()
        $CreatedShortcuts.Add($lnkPath)
    }
}

$CreatedRunKeys = New-Object System.Collections.Generic.List[string]
$RunKeyPath = "HKCU:\Software\Microsoft\Windows\CurrentVersion\Run"
if ($EnableAutostart) {
    $trayPath = Join-Path $InstallDir "fabric-tray.exe"
    if (Test-Path $trayPath) {
        $valName = "ComputeFabricTray"
        $cmdLine = "`"$trayPath`" --state-dir `"$StateDir`" --dashboard-url `"http://127.0.0.1:18080`""
        if (-not (Test-Path $RunKeyPath)) {
            New-Item -Path $RunKeyPath -Force | Out-Null
        }
        Set-ItemProperty -Path $RunKeyPath -Name $valName -Value $cmdLine
        $CreatedRunKeys.Add($valName)
    }
}

$AddedToPath = $false
if ($AddToPath) {
    $userPath = [Environment]::GetEnvironmentVariable("Path", "User")
    if ($null -eq $userPath) { $userPath = "" }
    $entries = @($userPath -split ";" | Where-Object { $_ -ne "" })
    if (-not ($entries | Where-Object { $_ -ieq $InstallDir })) {
        $newPath = (($entries + $InstallDir) -join ";")
        [Environment]::SetEnvironmentVariable("Path", $newPath, "User")
        $AddedToPath = $true
    }
}

$manifest = [ordered]@{
    schema_version    = 1
    installed_at      = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
    install_dir       = $InstallDir
    state_dir         = $StateDir
    demo_dir          = $DemoDir
    files             = $InstalledFiles
    shortcuts         = $CreatedShortcuts
    shortcut_folder   = if ($CreatedShortcuts.Count -gt 0) { $ShortcutFolder } else { "" }
    hkcu_run_values   = $CreatedRunKeys
    added_to_user_path = $AddedToPath
}
$manifestPath = Join-Path $InstallDir "install-manifest.json"
[System.IO.File]::WriteAllText($manifestPath, (($manifest | ConvertTo-Json -Depth 4) + "`n"), $Utf8NoBom)

Write-Host "Installed $($InstalledFiles.Count) files to $InstallDir in $([math]::Round($sw.Elapsed.TotalSeconds, 2))s."

if ($RunInit) {
    $fabricExe = Join-Path $InstallDir "fabric.exe"
    $initArgs = @("init", "worker", "--bin-dir", $InstallDir, "--worker-state", $StateDir, "--demo-workspace", $DemoDir, "--profile", $Profile, "--idle-threshold", $IdleThreshold)
    if (-not [string]::IsNullOrWhiteSpace($ControllerUrl)) { $initArgs += @("--controller-url", $ControllerUrl) }
    if (-not [string]::IsNullOrWhiteSpace($GrpcAddress)) { $initArgs += @("--grpc-address", $GrpcAddress) }
    if (-not [string]::IsNullOrWhiteSpace($CaPath)) { $initArgs += @("--ca", $CaPath) }
    if (-not [string]::IsNullOrWhiteSpace($DeviceName)) { $initArgs += @("--device-name", $DeviceName) }
    if ($TokenStdin) { $initArgs += "--token-stdin" }
    if ($NoStart) { $initArgs += "--no-start" }
    if ($Yes) { $initArgs += "--yes" }
    & $fabricExe @initArgs
    if ($LASTEXITCODE -ne 0) {
        throw "Guided onboarding ('fabric init worker') exited with code $LASTEXITCODE"
    }
} else {
    Write-Host "Next steps:"
    Write-Host "  1. Owner CLI setup:      & '$InstallDir\fabric.exe' init client"
    Write-Host "  2. Worker enrollment:    & '$InstallDir\fabric.exe' init worker --bin-dir '$InstallDir'"
    Write-Host "  3. Uninstall cleanly:    & '$InstallDir\uninstall-windows.ps1' -InstallDir '$InstallDir'"
}
