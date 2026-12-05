@echo off
rem AutoRig Masks Service on raptor (deploy/vehicle/masks-box.ps1). Loops forever; the task restarts it if cmd dies.
set PYTORCH_JIT=0
set HF_HUB_OFFLINE=1
set TRANSFORMERS_OFFLINE=1
set PYTHONIOENCODING=utf-8
set VEHICLE_MASKS_BOX=raptor
cd /d "C:\ProgramData\AutoRig\masks"
:loop
for %%F in ("C:\ProgramData\AutoRig\masks\logs\masks.out.log") do if %%~zF GTR 5000000 move /y "C:\ProgramData\AutoRig\masks\logs\masks.out.log" "C:\ProgramData\AutoRig\masks\logs\masks.out.log.1" >nul
"D:\ComfyUI_windows_portable\python_embeded\python.exe" -s "C:\ProgramData\AutoRig\masks\masks_service.py" --root "C:\ProgramData\AutoRig\masks" --port 8989 --device cuda --idle-unload 600 --box raptor >> "C:\ProgramData\AutoRig\masks\logs\masks.out.log" 2>&1
ping -n 11 127.0.0.1 >nul
goto loop
