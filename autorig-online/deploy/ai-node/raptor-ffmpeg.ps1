# raptor-ai: point ffmpeg_exe at the machine-wide Freestock bundle (C:\Program Files\Freestock\tools\bin).
$cfg = "D:\AI\ai-node\config.json"
$ts = Get-Date -Format yyyyMMdd-HHmmss
$text = [System.IO.File]::ReadAllText($cfg)
if ($text -match '"ffmpeg_exe"') { Write-Output "ffmpeg_exe already set"; exit 0 }
Copy-Item $cfg "$cfg.bak-mediaedit-$ts"
$line = '  "ffmpeg_exe": "C:\\Program Files\\Freestock\\tools\\bin\\ffmpeg.exe",'
$new = $text -replace '(\s*"listen_port":\s*5480,)', ('$1' + "`r`n" + $line)
[System.IO.File]::WriteAllText($cfg, $new, (New-Object System.Text.UTF8Encoding($false)))
$null = Get-Content $cfg -Raw | ConvertFrom-Json
Write-Output "config updated, backup $cfg.bak-mediaedit-$ts"
Select-String -Path $cfg -Pattern 'ffmpeg_exe|listen_port'
