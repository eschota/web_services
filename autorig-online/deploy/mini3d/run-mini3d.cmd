@echo off
rem AutoRig Mini3D Service on raptor (deploy/vehicle/mini3d-box.ps1). Loops forever; the task restarts it if cmd dies.
set PYTHONIOENCODING=utf-8
set PYTHONUTF8=1
rem the DiT checkpoints on a local SSD (Raptor's X: is a 14 TB HDD: 250-370 s per load from there)
set HY3DGEN_MODELS=C:\ProgramData\AutoRig\mini3d\models
cd /d "C:\ProgramData\AutoRig\mini3d"
:loop
for %%F in ("C:\ProgramData\AutoRig\mini3d\logs\mini3d.out.log") do if %%~zF GTR 5000000 move /y "C:\ProgramData\AutoRig\mini3d\logs\mini3d.out.log" "C:\ProgramData\AutoRig\mini3d\logs\mini3d.out.log.1" >nul
"D:\AI\HY3D2\Hunyuan3D2_WinPortable\python_standalone\python.exe" -X utf8 "C:\ProgramData\AutoRig\mini3d\mini3d_service.py" --root "C:\ProgramData\AutoRig\mini3d" --port 8990 --box raptor --hunyuan "D:\AI\HY3D2\Hunyuan3D2_WinPortable\Hunyuan3D-2" --hf "X:\orbit\nvs\hf" --idle-unload 900 --min-free-mb 5200 >> "C:\ProgramData\AutoRig\mini3d\logs\mini3d.out.log" 2>&1
ping -n 11 127.0.0.1 >nul
goto loop
