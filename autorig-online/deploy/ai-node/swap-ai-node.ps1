param(
    [Parameter(Mandatory = $true)][string]$Task,
    [string]$Dir = "C:\ProgramData\AutoRig\ai-node",
    [switch]$Rollback,
    [switch]$NoStart,
    [int]$IdleWaitMinutes = 20
)
# Replace ai_node.py with ai_node.py.new (backup ai_node.py.bak-mediaedit-<time>) and restart the node's task.
# -Rollback: restore the newest ai_node.py.bak-mediaedit-* and restart.
$ErrorActionPreference = "Stop"
$ts = Get-Date -Format yyyyMMdd-HHmmss
if ($Rollback) {
    $bak = Get-ChildItem $Dir -Filter "ai_node.py.bak-mediaedit-*" | Sort-Object LastWriteTime -Descending | Select-Object -First 1
    if (-not $bak) { throw "no backup" }
} else {
    if (-not (Test-Path "$Dir\ai_node.py.new")) { throw "ai_node.py.new missing" }
    Copy-Item "$Dir\ai_node.py" "$Dir\ai_node.py.bak-mediaedit-$ts"
}
$t = Get-ScheduledTask -TaskName $Task
# Idle gate: the node's own server-status must show nothing processing or pending (AI and media edit), twice in a row.
$cfg = Get-Content "$Dir\config.json" -Raw | ConvertFrom-Json
$port = if ($cfg.listen_port) { $cfg.listen_port } else { 5480 }
$tokenFile = if ($cfg.token_file) { $cfg.token_file } else { "token.txt" }
if (-not [System.IO.Path]::IsPathRooted($tokenFile)) { $tokenFile = Join-Path $Dir $tokenFile }
$token = (Get-Content $tokenFile -Raw).Trim()
$idleSeen = 0
$deadline = (Get-Date).AddMinutes($IdleWaitMinutes)
while ($true) {
    try {
        $s = Invoke-RestMethod -Uri "http://127.0.0.1:$port/api-converter-glb/server-status" -Headers @{Authorization = "Bearer $token"} -TimeoutSec 10
        $busy = [int]$s.tasks_summary.processing + [int]$s.tasks_summary.pending
        if ($s.media_edit) { $busy += [int]$s.media_edit.running + [int]$s.media_edit.pending }
    } catch { $busy = 0; Write-Output "status not readable ($($_.Exception.Message)); treating as idle" }
    if ($busy -eq 0) { $idleSeen++ } else { $idleSeen = 0 }
    if ($idleSeen -ge 2) { break }
    if ((Get-Date) -gt $deadline) { throw "node not idle within $IdleWaitMinutes min; nothing changed" }
    Start-Sleep -Milliseconds 700
}
Write-Output ("idle at " + (Get-Date -Format HH:mm:ss.fff))
Stop-ScheduledTask -TaskName $Task
Start-Sleep -Seconds 2
# The task's pythonw (ai_node.py in this folder) and its llama-server, if still alive.
$escaped = [regex]::Escape($Dir)
Get-CimInstance Win32_Process | Where-Object {
    ($_.Name -like "python*" -and $_.CommandLine -match $escaped -and $_.CommandLine -match "ai_node") -or
    ($_.Name -eq "llama-server.exe" -and $_.ExecutablePath -match $escaped)
} | ForEach-Object {
    Write-Output ("stopping leftover {0} {1}" -f $_.ProcessId, $_.Name)
    Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue
}
Start-Sleep -Seconds 1
if ($Rollback) {
    Copy-Item $bak.FullName "$Dir\ai_node.py" -Force
    Write-Output ("restored " + $bak.Name)
} else {
    Move-Item -Force "$Dir\ai_node.py.new" "$Dir\ai_node.py"
}
if (-not $NoStart) {
    Start-ScheduledTask -TaskName $Task
    Start-Sleep -Seconds 4
}
Write-Output ("task state: " + (Get-ScheduledTask -TaskName $Task).State)
Get-ChildItem $Dir -Filter "ai_node.py*" | Select-Object Name, Length, LastWriteTime | Format-Table -AutoSize | Out-String -Width 200
