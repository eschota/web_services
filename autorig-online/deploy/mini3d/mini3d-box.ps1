# Hunyuan3D-2mini service on a farm box (owner 2026-10-17: «делай мини-30»; deploy/vehicle/mini3d_service.py).
#
#   mini3d-box.ps1 -Mode Install -Box raptor [-Python <Hunyuan3D-2 portable python.exe>] [-Hunyuan <Hunyuan3D-2 dir>] [-Hf <HF_HOME>]
#   mini3d-box.ps1 -Mode Start|Stop|Status|Uninstall
#
# Weights: $Root\models	encent\Hunyuan3D-2mini\{hunyuan3d-dit-v2-mini,hunyuan3d-dit-v2-mini-turbo}\{config.yaml,
# model.fp16.safetensors} (3.8 GB each, DiT + VAE + DINOv2 in one file), copied once per site and then over the LAN.
# Install writes run-mini3d.cmd beside mini3d_service.py (already copied into -Root) and registers the scheduled task
# «AutoRig Mini3D Service» (SYSTEM, at startup, restart on failure) on 127.0.0.1:$Port. The VPS reaches it through the
# box's SSH tunnel (raptor: autorig-masks-raptor-tunnel.service, conf line raptor-mini3d 48288 19828 8990).
param(
    [ValidateSet("Install", "Start", "Stop", "Status", "Uninstall")][string]$Mode = "Status",
    [string]$Root = "C:\ProgramData\AutoRig\mini3d",
    [string]$Python = "D:\AI\HY3D2\Hunyuan3D2_WinPortable\python_standalone\python.exe",
    [string]$Hunyuan = "D:\AI\HY3D2\Hunyuan3D2_WinPortable\Hunyuan3D-2",
    [string]$Hf = "X:\orbit\nvs\hf",
    [string]$Box = $env:COMPUTERNAME.ToLower(),
    [int]$Port = 8990,
    [int]$IdleUnload = 900,
    [int]$MinFreeMb = 5200
)
$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"
$TaskName = "AutoRig Mini3D Service"
function Health { try { return (Invoke-WebRequest -UseBasicParsing "http://127.0.0.1:$Port/health" -TimeoutSec 5).Content } catch { return "" } }
function Kill-Service {
    Get-CimInstance Win32_Process -Filter "Name='python.exe'" | Where-Object { $_.CommandLine -like "*mini3d_service.py*" } |
        ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue; "killed python $($_.ProcessId)" }
}
switch ($Mode) {
    "Install" {
        foreach ($need in @($Python, (Join-Path $Hunyuan "hy3dgen\shapegen\pipelines.py"), (Join-Path $Root "mini3d_service.py"))) {
            if (-not (Test-Path $need)) { throw "missing $need" }
        }
        New-Item -ItemType Directory -Force (Join-Path $Root "logs") | Out-Null
        $log = Join-Path $Root "logs\mini3d.out.log"
        $cmd = @"
@echo off
rem AutoRig Mini3D Service on $Box (deploy/vehicle/mini3d-box.ps1). Loops forever; the task restarts it if cmd dies.
set PYTHONIOENCODING=utf-8
set PYTHONUTF8=1
rem the DiT checkpoints on a local SSD (Raptor's X: is a 14 TB HDD: 250-370 s per load from there)
set HY3DGEN_MODELS=$Root\models
cd /d "$Root"
:loop
for %%F in ("$log") do if %%~zF GTR 5000000 move /y "$log" "$log.1" >nul
"$Python" -X utf8 "$Root\mini3d_service.py" --root "$Root" --port $Port --box $Box --hunyuan "$Hunyuan" --hf "$Hf" --idle-unload $IdleUnload --min-free-mb $MinFreeMb >> "$log" 2>&1
ping -n 11 127.0.0.1 >nul
goto loop
"@
        Set-Content -Path (Join-Path $Root "run-mini3d.cmd") -Value $cmd -Encoding ASCII
        $a = New-ScheduledTaskAction -Execute "cmd.exe" -Argument "/c `"$Root\run-mini3d.cmd`"" -WorkingDirectory $Root
        $t = New-ScheduledTaskTrigger -AtStartup
        $s = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable `
            -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -MultipleInstances IgnoreNew
        $p = New-ScheduledTaskPrincipal -UserId "SYSTEM" -LogonType ServiceAccount -RunLevel Highest
        Register-ScheduledTask -TaskName $TaskName -Action $a -Trigger $t -Settings $s -Principal $p `
            -Description "Vehicles: Hunyuan3D-2mini (mini30 / mini-turbo) on 127.0.0.1:$Port; deploy/vehicle/mini3d-box.ps1" -Force | Out-Null
        Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
        Kill-Service
        Start-ScheduledTask -TaskName $TaskName
        Start-Sleep 12
        "health: " + (Health)
    }
    "Start" { Start-ScheduledTask -TaskName $TaskName; Start-Sleep 10; "health: " + (Health) }
    "Stop" { Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue; Kill-Service }
    "Uninstall" { Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue; Kill-Service; Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false }
    default { (Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue | Select-Object TaskName, State | Out-String); "health: " + (Health) }
}
