# ComfyMinerGuard

Portable monitor for the temporary unsafe period where ComfyUI is exposed to an external image pipeline.

## Install

Copy this folder to a stable location, for example:

```powershell
C:\Program Files\ComfyMinerGuard\
```

Then run an elevated PowerShell, or let `install.ps1` request UAC:

```powershell
PowerShell -ExecutionPolicy Bypass -File "C:\Program Files\ComfyMinerGuard\install.ps1" -ComfyRoot "D:\ComfyUI_windows_portable" -Start
```

The installer creates:

- `C:\ProgramData\ComfyMinerGuard\config.json`
- `C:\ProgramData\ComfyMinerGuard\state.json`
- `C:\ProgramData\ComfyMinerGuard\logs\*.jsonl`
- scheduled task `\ComfyMinerGuard\Monitor`
- ComfyUI prompt guard custom node: `ComfyUI\custom_nodes\ComfyMinerPromptGuard`

## Minimal Config

The generated config intentionally stays small:

```json
{
  "enabled": true,
  "comfyRoots": ["D:\\ComfyUI_windows_portable"],
  "comfyApiUrls": ["http://127.0.0.1:8588"],
  "actionMode": "clean",
  "customNodePolicy": "baseline-plus-denylist",
  "useFileWatchers": true,
  "quickScanIntervalSeconds": 20,
  "promptAuditIntervalSeconds": 60,
  "fullScanIntervalMinutes": 30,
  "deepScanIntervalHours": 168,
  "scanDebounceSeconds": 3,
  "logRetentionDays": 30,
  "maxLogFileMb": 5,
  "maxTotalLogMb": 50,
  "deepScanEnabled": true
}
```

Advanced defaults live in `comfy_miner_guard.py` and can be overridden in config only when needed.

## Commands

```powershell
.\comfy_guard.ps1 status
.\comfy_guard.ps1 run-once --dry-run
.\comfy_guard.ps1 run-once --full
.\comfy_guard.ps1 run-once --full --deep
.\comfy_guard.ps1 allow-node "TrustedCustomNodeFolder"
.\comfy_guard.ps1 uninstall
```

## What It Watches

- Miner processes and process command lines.
- Exact Rigel/XMRig artifacts under ComfyUI and common Windows locations.
- Suspicious persistence: Run keys, scheduled tasks, services, startup folders, WMI consumers, Defender exclusions, firewall rules.
- Dangerous or unexpected custom nodes.
- ComfyUI prompt history/queue for malicious payload traces.
- Prompt guard blocks dangerous node classes and miner/downloader payloads before execution.

Logs are compact JSONL events, deduplicated and rotated by size/retention.
