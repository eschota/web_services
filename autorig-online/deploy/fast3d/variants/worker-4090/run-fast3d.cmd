@echo off
set HY3DGEN_MODELS=R:\autorig\.runtime\fast3d\models
set HF_HOME=R:\autorig\.runtime\fast3d\hf
set PYTHONUTF8=1
set PYTHONIOENCODING=utf-8
rem pymeshlab's floater pass writes temp PLYs: never on C: (2 GB free on this PC, 2026-10-17 ??Output Stream Error??)
set TMP=R:\autorig\.runtime\fast3d\tmp
set TEMP=R:\autorig\.runtime\fast3d\tmp
cd /d "R:\autorig\.runtime\fast3d"
:loop
"R:\ComfyUI_windows_portable\python_embeded\python.exe" -X utf8 "R:\autorig\.runtime\fast3d\fast3d_service.py" --root "R:\autorig\.runtime\fast3d" --port 8990 --box worker-4090 --hunyuan "R:\autorig\.runtime\fast3d\Hunyuan3D-2" --pylib "R:\autorig\.runtime\fast3d\pylib" --hf "R:\autorig\.runtime\fast3d\hf" --max-batch 8 --idle-unload 1800 --min-free-mb 5200 --comfy http://127.0.0.1:8988 --keep 2 --yield-3d 1 --exit-on-unload 1 >> "R:\autorig\.runtime\fast3d\logs\fast3d.out.log" 2>> "R:\autorig\.runtime\fast3d\logs\fast3d.err.log"
ping -n 6 127.0.0.1 >nul
goto loop
