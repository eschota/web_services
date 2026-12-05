@echo off
rem AutoRig Masks Service on f13 (deploy/vehicle/masks-box.ps1). Loops forever; the task restarts it if cmd dies.
set PYTORCH_JIT=0
set HF_HUB_OFFLINE=1
set TRANSFORMERS_OFFLINE=1
set PYTHONIOENCODING=utf-8
set VEHICLE_MASKS_BOX=f13
cd /d "C:\ProgramData\AutoRig\masks"
:loop
for %%F in ("C:\ProgramData\AutoRig\masks\logs\masks.out.log") do if %%~zF GTR 5000000 move /y "C:\ProgramData\AutoRig\masks\logs\masks.out.log" "C:\ProgramData\AutoRig\masks\logs\masks.out.log.1" >nul
"C:\AI\HY3D2\Hunyuan3D2_WinPortable\python_standalone\python.exe" -s "C:\ProgramData\AutoRig\masks\masks_service.py" --root "C:\ProgramData\AutoRig\masks" --port 8989 --device cuda --idle-unload 120 --box f13 >> "C:\ProgramData\AutoRig\masks\logs\masks.out.log" 2>&1
ping -n 11 127.0.0.1 >nul
goto loop
