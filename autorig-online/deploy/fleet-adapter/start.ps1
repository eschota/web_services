# worker-4090 3D side: starts whatever piece is missing. Idempotent.
# Run at logon and every minute by the scheduled task "AutoRig 4090 3D Adapter", through
# start-hidden.vbs so no console window ever flashes on the owner's desktop (games run here).
#
#   gate.py     127.0.0.1:8987 -> ComfyUI 127.0.0.1:8988; control 127.0.0.1:18778 (loopback only)
#               renderfin's door to the card: answers 423 gpu_leased while a 3D lease is live
#   adapter.py  127.0.0.1:18777  converter API for the site's /api/3dmodel (Hunyuan3D-2.1 on demand)
#   ssh -R 15409:127.0.0.1:18777 autorig-vps   site    -> adapter
#   ssh -R 19410:127.0.0.1:8987  autorig-vps   renderfin (worker-4090 render_server_url) -> gate -> ComfyUI
#
# The ComfyUI render worker itself (port 8988, tunnel 19409) belongs to
# R:\autorig\autorig-online\deploy\onlyrender\worker-4090.ps1 and is never started or stopped here.
# A file named PAUSE next to adapter.py makes it refuse new 3D jobs; a file named DISABLED here makes
# this script start nothing.
#
# WMI is not trusted for anything destructive (2026-10-03 03:47: under memory pressure it listed 1 of 3
# ssh processes, without an error). Liveness comes from the health URLs, netstat and PID files
# (pids\*.pid, checked with Get-Process); a WMI command-line scan is only used to adopt a process that
# has no PID file yet, and only when its answer is complete.
$ErrorActionPreference = 'Continue'
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
$py = 'C:\AI\HY3D2\Hunyuan3D2_WinPortable\python_standalone\python.exe'
$env:PYTHONUTF8 = '1'
$env:PYTHONIOENCODING = 'utf-8'
# Owner 2026-11-21 «сделай чтобы принимал»: 24 GiB floor refused at 21-22 GiB available (Chrome ~16 GB); mmgp offloads, pagefile backs the rest.
$env:HY_RAM_FLOOR_GB = '16'
$logFile = Join-Path $here 'start.log'
$pidDir = Join-Path $here 'pids'
New-Item -ItemType Directory -Force -Path $pidDir | Out-Null

function Write-Log([string]$Message) {
    try {
        if ((Test-Path $logFile) -and (Get-Item $logFile).Length -gt 2MB) { Move-Item $logFile "$logFile.1" -Force }
        ('[{0}] {1}' -f (Get-Date -Format 'yyyy-MM-dd HH:mm:ss'), $Message) | Add-Content -Path $logFile -Encoding UTF8
    } catch { }
}

function Test-Url([string]$Url) {
    try { return (Invoke-WebRequest -UseBasicParsing -Uri $Url -TimeoutSec 8).StatusCode -eq 200 } catch { return $false }
}

# Owner of a LISTENING loopback port from netstat (no WMI), or $null.
function Get-PortOwner([int]$Port) {
    $hit = netstat -ano -p TCP | Select-String -Pattern ('^\s*TCP\s+127\.0\.0\.1:{0}\s+\S+\s+LISTENING\s+(\d+)' -f $Port) |
           Select-Object -First 1
    if ($hit) { return [int]$hit.Matches[0].Groups[1].Value }
    return $null
}

# $null = no PID file (unknown), 0 = the recorded process is gone, >0 = alive with the expected name.
function Get-RecordedPid([string]$Name, [string]$ProcessName) {
    $file = Join-Path $pidDir "$Name.pid"
    if (-not (Test-Path $file)) { return $null }
    $id = 0
    [void][int]::TryParse(((Get-Content $file -Raw) -as [string]).Trim(), [ref]$id)
    if ($id -le 0) { return 0 }
    $p = Get-Process -Id $id -ErrorAction SilentlyContinue
    if ($p -and $p.ProcessName -eq $ProcessName) { return $id }
    return 0
}

function Set-RecordedPid([string]$Name, [int]$Id) { Set-Content -Path (Join-Path $pidDir "$Name.pid") -Value $Id }

function Ensure-Python([string]$Script, [string]$HealthUrl) {
    if (Test-Url $HealthUrl) { return }
    Start-Sleep -Seconds 10
    if (Test-Url $HealthUrl) { return }
    $stem = [IO.Path]::GetFileNameWithoutExtension($Script)
    $port = ([uri]$HealthUrl).Port
    $owner = Get-PortOwner $port
    if ($owner) {
        # Listening but silent: a hung process or a slow start. Look once more, then restart it if it is ours.
        Start-Sleep -Seconds 15
        if (Test-Url $HealthUrl) { return }
        $p = Get-Process -Id $owner -ErrorAction SilentlyContinue
        if (-not $p -or $p.ProcessName -ne 'python') {
            Write-Log "port $port is held by $($p.ProcessName) (pid $owner), not by $Script; left alone"
            return
        }
        Write-Log "$Script (pid $owner) holds port $port but does not answer $HealthUrl; restarting it"
        Stop-Process -Id $owner -Force -ErrorAction SilentlyContinue
        Start-Sleep -Seconds 2
    }
    $proc = Start-Process $py -ArgumentList @('-u', (Join-Path $here $Script)) -WorkingDirectory $here -WindowStyle Hidden `
        -RedirectStandardOutput (Join-Path $here "$stem.stdout.log") -RedirectStandardError (Join-Path $here "$stem.stderr.log") -PassThru
    Set-RecordedPid $stem $proc.Id
    Write-Log "$Script started (pid $($proc.Id))"
}

# This PC's VPN reconnects now and then (2026-10-03 03:09, 03:12, 03:20-03:30): every ssh tunnel dies and the
# VPS keeps the dead session's listener for up to ClientAliveInterval 120 s x 3, so a new tunnel with
# ExitOnForwardFailure exits at once. When OUR tunnel is known to be gone, whatever still holds the port on the
# VPS is stale: /home/debian/fleet4090/clear_stale_port.sh (whitelist 15409/19410, debian-owned sshd children
# only) ends it before the new tunnel starts.
function Ensure-Tunnel([string]$Spec) {
    $port = $Spec.Split(':')[0]
    $name = "tunnel-$port"
    $known = Get-RecordedPid $name 'ssh'
    if ($known -gt 0) { return }
    if ($null -eq $known) {
        # No PID file yet (tunnel started by an older version or by hand): adopt it from a COMPLETE WMI answer.
        try {
            $wmi = @(Get-CimInstance Win32_Process -Filter "Name='ssh.exe'" -ErrorAction Stop)
        } catch { Write-Log "WMI unreadable; $Spec left as is"; return }
        $all = @(Get-Process -Name ssh -ErrorAction SilentlyContinue)
        if ($wmi.Count -ne $all.Count) { Write-Log "WMI lists $($wmi.Count) of $($all.Count) ssh processes; $Spec left as is"; return }
        $mine = @($wmi | Where-Object { $_.CommandLine -match [regex]::Escape($Spec) })
        if ($mine.Count -gt 0) { Set-RecordedPid $name ([int]$mine[0].ProcessId); Write-Log "tunnel $Spec adopted (pid $($mine[0].ProcessId))"; return }
    }
    $cleared = & ssh.exe -o BatchMode=yes -o ConnectTimeout=15 autorig-vps "bash ~/fleet4090/clear_stale_port.sh $port" 2>&1
    if ($cleared) { Write-Log "VPS port ${port}: $cleared" }
    $proc = Start-Process ssh.exe -WindowStyle Hidden -PassThru -ArgumentList @('-N', '-R', $Spec,
        '-o', 'ExitOnForwardFailure=yes', '-o', 'ServerAliveInterval=15', '-o', 'ServerAliveCountMax=2',
        '-o', 'ConnectTimeout=20', '-o', 'BatchMode=yes', 'autorig-vps')
    Set-RecordedPid $name $proc.Id
    Start-Sleep -Seconds 10
    if (Get-Process -Id $proc.Id -ErrorAction SilentlyContinue) {
        Write-Log "tunnel $Spec started (pid $($proc.Id))"
    } else {
        Write-Log "tunnel $Spec exited right after start (network down or port still bound); next run retries"
    }
}

if (Test-Path (Join-Path $here 'DISABLED')) { exit 0 }
Ensure-Python 'gate.py' 'http://127.0.0.1:18778/status'
Ensure-Python 'adapter.py' 'http://127.0.0.1:18777/healthz'
Ensure-Tunnel '15409:127.0.0.1:18777'
Ensure-Tunnel '19410:127.0.0.1:8987'
