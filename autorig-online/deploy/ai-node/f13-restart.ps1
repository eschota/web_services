$Dir = 'C:\ProgramData\AutoRig\ai-node'; $Task = 'AutoRig AI Node F13'
$py = 'C:\Users\user\AppData\Local\Programs\Python\Python313\python.exe'
Stop-ScheduledTask -TaskName $Task; Start-Sleep 2
$escaped = [regex]::Escape($Dir)
Get-CimInstance Win32_Process | ? { ($_.Name -like 'python*' -and $_.CommandLine -match $escaped -and $_.CommandLine -match 'ai_node') -or ($_.Name -eq 'llama-server.exe' -and $_.ExecutablePath -match $escaped) } | % { "stopping $($_.ProcessId) $($_.Name)"; Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
Start-Sleep 1
& $py "$Dir\f13-switch.py"
Push-Location $Dir; & $py ai_node.py --config config.json --check; Pop-Location
Start-ScheduledTask -TaskName $Task; Start-Sleep 5
"task state: " + (Get-ScheduledTask -TaskName $Task).State
