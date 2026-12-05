# Swap in masks_service.py.new (boxes input, 2026-10-16) atomically, keep a backup, restart the python (run-masks.cmd loops)
$f = "C:\ProgramData\AutoRig\masks\masks_service.py"
$new = $f + ".new"
if (-not (Test-Path $new)) { "no .new"; exit 1 }
"new  " + (Get-FileHash $new).Hash.Substring(0, 16)
Copy-Item $f ($f + ".bak-20261016") -Force
Move-Item -Force $new $f
"live " + (Get-FileHash $f).Hash.Substring(0, 16)
Get-CimInstance Win32_Process -Filter "Name='python.exe'" | Where-Object { $_.CommandLine -like "*masks_service.py*" } |
    ForEach-Object { Stop-Process -Id $_.ProcessId -Force; "killed " + $_.ProcessId }
