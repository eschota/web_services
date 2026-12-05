param(
    [Parameter(Position = 0)]
    [ValidateSet("status", "run-once", "monitor", "uninstall", "allow-node")]
    [string]$Command = "status",

    [string]$Config = "C:\ProgramData\ComfyMinerGuard\config.json",

    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$RemainingArgs
)

$ErrorActionPreference = "Stop"

function Get-PythonCommand {
    $roots = @()
    if (Test-Path -LiteralPath $Config) {
        try {
            $cfg = Get-Content -LiteralPath $Config -Raw | ConvertFrom-Json
            if ($cfg.comfyRoots) {
                $roots = @($cfg.comfyRoots)
            }
        } catch {}
    }

    foreach ($root in $roots) {
        $embedded1 = Join-Path $root "python_embeded\python.exe"
        $embedded2 = Join-Path $root "python_embedded\python.exe"
        if (Test-Path -LiteralPath $embedded1) {
            return @{ File = $embedded1; Args = @() }
        }
        if (Test-Path -LiteralPath $embedded2) {
            return @{ File = $embedded2; Args = @() }
        }
    }

    if (Get-Command py.exe -ErrorAction SilentlyContinue) {
        return @{ File = "py.exe"; Args = @("-3") }
    }
    if (Get-Command python.exe -ErrorAction SilentlyContinue) {
        return @{ File = "python.exe"; Args = @() }
    }
    throw "Python was not found."
}

$script = Join-Path $PSScriptRoot "comfy_miner_guard.py"
if (-not (Test-Path -LiteralPath $script)) {
    throw "comfy_miner_guard.py was not found next to comfy_guard.ps1: $script"
}

$python = Get-PythonCommand
$guardArgs = @($script, $Command, "--config", $Config)
if ($RemainingArgs) {
    $guardArgs += $RemainingArgs
}

& $python.File @($python.Args + $guardArgs)
exit $LASTEXITCODE
