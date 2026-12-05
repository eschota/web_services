@echo off
rem AutoRig Fast 3D on f1 (deploy/fast3d/fast3d-box.ps1). Loops forever; the task restarts it if cmd dies.
set PYTHONIOENCODING=utf-8
set PYTHONUTF8=1
set HY3DGEN_MODELS=C:\ProgramData\AutoRig\fast3d\models
cd /d "C:\ProgramData\AutoRig\fast3d"
:loop
for %%F in ("C:\ProgramData\AutoRig\fast3d\logs\fast3d.out.log") do if %%~zF GTR 5000000 move /y "C:\ProgramData\AutoRig\fast3d\logs\fast3d.out.log" "C:\ProgramData\AutoRig\fast3d\logs\fast3d.out.log.1" >nul
"C:\AI\HY3D2\Hunyuan3D2_WinPortable\python_standalone\python.exe" -X utf8 "C:\ProgramData\AutoRig\fast3d\fast3d_service.py" --root "C:\ProgramData\AutoRig\fast3d" --port 8990 --box f1 --hunyuan "C:\AI\HY3D2\Hunyuan3D2_WinPortable\Hunyuan3D-2" --hf "C:\ProgramData\AutoRig\fast3d\hf" --pylib "" --dtype fp16 --max-batch 2 --idle-unload 900 --min-free-mb 5200 >> "C:\ProgramData\AutoRig\fast3d\logs\fast3d.out.log" 2>&1
ping -n 11 127.0.0.1 >nul
goto loop
