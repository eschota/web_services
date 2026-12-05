# Qwen4-35B-A3B UD-IQ4_XS + mmproj-F16 for the f13 AI node (2026-12-04, 32 GB RAM box)
$dst = 'C:\ProgramData\AutoRig\ai-node\models'
$log = "$dst\qwen4-download.log"
$base = 'https://huggingface.co/unsloth/Qwen4-35B-A3B-GGUF/resolve/main'
$files = @(
  @('UD-IQ4_XS/Qwen4-35B-A3B-UD-IQ4_XS-00001-of-00002.gguf','Qwen4-35B-A3B-UD-IQ4_XS-00001-of-00002.gguf'),
  @('UD-IQ4_XS/Qwen4-35B-A3B-UD-IQ4_XS-00002-of-00002.gguf','Qwen4-35B-A3B-UD-IQ4_XS-00002-of-00002.gguf'),
  @('mmproj-F16.gguf','qwen4-35b-a3b-mmproj-F16.gguf'))
Remove-Item "$dst\qwen4-download.done" -ErrorAction SilentlyContinue
foreach ($p in $files) {
  $src = $p[0]; $n = $p[1]
  for ($i = 0; $i -lt 10; $i++) {
    "$(Get-Date -f s) start $n try $i" | Add-Content $log
    & curl.exe -L -C - --retry 20 --retry-delay 5 -s -S -o "$dst\$n" "$base/$src" 2>> $log
    $rc = $LASTEXITCODE
    "$(Get-Date -f s) end $n exit=$rc size=$((Get-Item "$dst\$n").Length)" | Add-Content $log
    if ($rc -eq 0) { break }
    Start-Sleep 10
  }
}
'DONE' | Set-Content "$dst\qwen4-download.done"
