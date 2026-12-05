param(
    [Parameter(Mandatory = $true)]
    [string]$ComfyRoot,

    [string]$Config = "C:\ProgramData\ComfyMinerGuard\config.json",

    [string]$InstallDir = "C:\Program Files\ComfyMinerGuard",

    [switch]$Start,

    [switch]$ForceBaseline
)

$ErrorActionPreference = "Stop"

function Test-IsAdmin {
    $identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    $principal = New-Object Security.Principal.WindowsPrincipal($identity)
    return $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
}

function Invoke-SelfElevated {
    $args = @(
        "-NoProfile",
        "-ExecutionPolicy", "Bypass",
        "-File", $PSCommandPath,
        "-ComfyRoot", $ComfyRoot,
        "-Config", $Config,
        "-InstallDir", $InstallDir
    )
    if ($Start) { $args += "-Start" }
    if ($ForceBaseline) { $args += "-ForceBaseline" }
    Start-Process -FilePath "powershell.exe" -ArgumentList $args -Verb RunAs
}

function Copy-UtilityToInstallDir {
    $sourceDir = $PSScriptRoot.TrimEnd('\')
    $destDir = $InstallDir.TrimEnd('\')
    if ($sourceDir -ieq $destDir) {
        return $sourceDir
    }

    New-Item -ItemType Directory -Path $destDir -Force | Out-Null
    $files = @(
        "comfy_miner_guard.py",
        "comfy_miner_cleanup.py",
        "install.ps1",
        "comfy_guard.ps1",
        "README_ComfyMinerGuard.md"
    )
    foreach ($file in $files) {
        $src = Join-Path $sourceDir $file
        if (Test-Path -LiteralPath $src) {
            Copy-Item -LiteralPath $src -Destination (Join-Path $destDir $file) -Force
        }
    }
    return $destDir
}

function Get-PythonCommand {
    $embedded1 = Join-Path $ComfyRoot "python_embeded\python.exe"
    $embedded2 = Join-Path $ComfyRoot "python_embedded\python.exe"
    if (Test-Path -LiteralPath $embedded1) {
        return @{ File = $embedded1; Args = @() }
    }
    if (Test-Path -LiteralPath $embedded2) {
        return @{ File = $embedded2; Args = @() }
    }
    if (Get-Command py.exe -ErrorAction SilentlyContinue) {
        return @{ File = "py.exe"; Args = @("-3") }
    }
    if (Get-Command python.exe -ErrorAction SilentlyContinue) {
        return @{ File = "python.exe"; Args = @() }
    }
    throw "Python was not found. Expected ComfyUI embedded Python under $ComfyRoot or py.exe/python.exe in PATH."
}

if (-not (Test-IsAdmin)) {
    Write-Host "Administrator rights are required to register the scheduled task. Requesting UAC..."
    Invoke-SelfElevated
    exit 0
}

$runtimeDir = Copy-UtilityToInstallDir

$script = Join-Path $runtimeDir "comfy_miner_guard.py"
if (-not (Test-Path -LiteralPath $script)) {
    throw "comfy_miner_guard.py was not found next to install.ps1: $script"
}

$python = Get-PythonCommand
$guardArgs = @($script, "install", "--comfy-root", $ComfyRoot, "--config", $Config)
if ($Start) { $guardArgs += "--start" }
if ($ForceBaseline) { $guardArgs += "--force-baseline" }

Write-Host "Installing ComfyMinerGuard..."
Write-Host "Utility dir: $runtimeDir"
Write-Host "Comfy root: $ComfyRoot"
Write-Host "Config: $Config"
& $python.File @($python.Args + $guardArgs)
if ($LASTEXITCODE -ne 0) {
    throw "ComfyMinerGuard install failed with exit code $LASTEXITCODE."
}

Write-Host "Done."
