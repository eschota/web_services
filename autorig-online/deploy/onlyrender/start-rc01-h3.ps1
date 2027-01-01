# H3-capable runtime for the same physical worker-4090. No second registry entry.
[CmdletBinding()]
param([ValidateSet(8988,18296)][int]$Port=8988,[ValidateRange(3,10)][double]$ReserveGB=5.5)
$ErrorActionPreference='Stop'
$root='C:/AssetStoreWork/RealCars/work/RC01/R03'
$legacy='R:/ComfyUI_windows_portable/ComfyUI'
$python='R:/ComfyUI_windows_portable/python_embeded/python.exe'
$base="$root/farm-$Port"
$expected='cf82f2ac9899a04303c1b7cdbbfb17e5c74d0733'
if((git -C "$root/ComfyUI" rev-parse HEAD).Trim() -ne $expected){throw 'Unexpected ComfyUI checkout'}
foreach($part in @('runtime','boot.py','models/vae/minimax_h3_video_vae_fp16.safetensors','models/vae/minimax_h3_audio_vae_fp32.safetensors','models/loras/minimax_h3_fl2v_turbo_4step_v1.2_768p_comfyui_bf16.safetensors','models/text_encoders/qwen3vl_32b_minimax_h3_nvfp4_awq.safetensors')){
 if(!(Test-Path -LiteralPath "$root/$part")){throw "Missing runtime component $part"}
}
if(!(Test-Path -LiteralPath "$legacy/custom_nodes/comfyui_controlnet_aux")){throw 'Existing control preprocessors missing'}
foreach($folder in @('input','output','temp','user','hf','torch','cuda')){
 New-Item -ItemType Directory -Force -Path "$base/$folder" | Out-Null
}
if(Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction SilentlyContinue){throw "ComfyUI port $Port is occupied"}
# A separate Windows graphics workload can occupy VRAM that a CUDA estimate
# still treats as available. Keep a margin for transient attention buffers.
# Measure BEFORE starting the worker so its own weights do not count twice.
function Get-OnlyRenderReserveGB([double]$UsedMiB, [double]$TotalMiB) {
    if ($TotalMiB -lt 21000 -or $UsedMiB -lt 0 -or $UsedMiB -gt $TotalMiB) { return 5.5 }
    $budget = [math]::Ceiling(2.0 * ($UsedMiB / 1024.0 + 1.5)) / 2.0
    return [math]::Min(10.0,[math]::Max(5.5,$budget))
}
if (-not $PSBoundParameters.ContainsKey('ReserveGB')) {
    try {
        $gpuRows = @(& nvidia-smi.exe --query-gpu=name,memory.used,memory.total --format=csv,noheader,nounits 2>$null)
        $gpuLine = $gpuRows | Where-Object { $_ -match 'RTX 4090\s*,' } | Select-Object -First 1
        if ($gpuLine -match 'RTX 4090\s*,\s*(\d+)\s*,\s*(\d+)\s*$') {
            $beforeMiB = [double]$Matches[1]
            $totalMiB = [double]$Matches[2]
            $ReserveGB = Get-OnlyRenderReserveGB $beforeMiB $totalMiB
            Write-Host ("Before OnlyRender {0} MiB used of {1} MiB. VRAM reserve {2} GiB." -f $beforeMiB,$totalMiB,$ReserveGB)
        }
    } catch { Write-Warning "VRAM inventory unavailable. Using the configured reserve." }
}
$env:TEMP="$base/temp";$env:TMP=$env:TEMP;$env:HF_HOME="$base/hf";$env:TORCH_HOME="$base/torch";$env:CUDA_CACHE_PATH="$base/cuda"
$env:TRITON_CACHE_DIR="$base/torch/triton";$env:TORCHINDUCTOR_CACHE_DIR="$base/torch/inductor"
$env:PYTHONPATH='';$env:PYTHONDONTWRITEBYTECODE='1'
$env:HF_HUB_OFFLINE='1';$env:TRANSFORMERS_OFFLINE='1';$env:COMFYUI_FOCUS_MODE='1'
$opts=@('-B','-s',"$root/boot.py",'--listen','127.0.0.1','--port',"$Port",'--disable-all-custom-nodes','--whitelist-custom-nodes','comfyui_controlnet_aux','--disable-api-nodes','--disable-auto-launch','--cache-none','--preview-method','none','--base-directory',$legacy,'--extra-model-paths-config',"$root/paths.yaml",'--input-directory',"$base/input",'--output-directory',"$base/output",'--temp-directory',"$base/temp",'--user-directory',"$base/user",'--database-url',"sqlite:///$base/local.db",'--reserve-vram',$ReserveGB.ToString([cultureinfo]::InvariantCulture),'--disable-dynamic-vram','--disable-smart-memory')
$p=Start-Process -FilePath $python -ArgumentList $opts -WorkingDirectory "$root/ComfyUI" -WindowStyle Hidden -PassThru -RedirectStandardOutput "$base/worker.log" -RedirectStandardError "$base/worker.err.log"
$p.Id|Set-Content "$base/worker.pid"
for($i=0;$i -lt 100;$i++){
 Start-Sleep -Seconds 1
 if($p.HasExited){throw "Worker exited, see $base/worker.err.log"}
 $conn=Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue
 if($conn -and $conn.OwningProcess -eq $p.Id){
  $stats=Invoke-RestMethod "http://127.0.0.1:$Port/system_stats" -TimeoutSec 12
  if($stats.system.comfyui_version -ne '0.50.0'){throw 'Unexpected version'}
  Write-Output "worker-4090 $Port H3 0.50.0 PID $($p.Id)";return
 }
}
throw 'Readiness timeout'
