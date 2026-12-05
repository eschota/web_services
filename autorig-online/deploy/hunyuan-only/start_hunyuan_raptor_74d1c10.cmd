@echo off
setlocal
set "CODE_ROOT=C:\3d\AutoRigConverterReleases\74d1c10aa33764b6cc2283e9c94619a34c9f89c5"
set "RUNTIME_ROOT=D:\AI\HY3D2\Hunyuan3D2_WinPortable"
set "TOKEN_FILE=C:\ProgramData\AutoRig\hunyuan_api_token"
set "CONVERTER_CAPABILITY_MODE=hunyuan_only"
set "HUNYUAN_IMAGE_TO_3D_ENABLED=1"
set "HUNYUAN_RUNTIME_ROOT=D:\AI\HY3D2\Hunyuan3D2_WinPortable"
set "HUNYUAN_WORK_ROOT=D:\AI\HY3D2\Hunyuan3D2_WinPortable\service_cache"
set "HUNYUAN_PUBLIC_STORAGE_PATH=D:\AI\HY3D2\public"
set "HUNYUAN_SERVICE_STATE_ROOT=C:\ProgramData\AutoRig\hunyuan_state"
set "HUNYUAN_BLENDER_PATH=C:\Program Files\Blender Foundation\Blender 4.3\blender.exe"
set "HUNYUAN_MIN_VRAM_FREE_MB=7000"
set "GPU_ARBITER_URL=http://127.0.0.1:5199"
set "GPU_ARBITER_TOKEN_FILE=C:\ProgramData\AutoRig\gpu_arbiter_token"
set "GLB_SERVER_PORT=5198"
set "CUDA_PATH=D:\AI\HY3D2\CUDA\v12.6"
set "CUDA_HOME=D:\AI\HY3D2\CUDA\v12.6"
set "PATH=%CUDA_PATH%\bin;D:\AI\HY3D2\Hunyuan3D2_WinPortable\python_standalone\Lib\site-packages\torch\lib;%PATH%"
set "PYTHONUNBUFFERED=1"
set /p HUNYUAN_API_TOKEN=<"%TOKEN_FILE%"
cd /d "%CODE_ROOT%"
:run
"D:\AI\HY3D2\Hunyuan3D2_WinPortable\python_standalone\python.exe" -u "C:\3d\AutoRigConverterReleases\74d1c10aa33764b6cc2283e9c94619a34c9f89c5\webserver_hunyuan_only.py" --port 5198 1>>"C:\ProgramData\AutoRig\logs\hunyuan_server.stdout.log" 2>>"C:\ProgramData\AutoRig\logs\hunyuan_server.stderr.log"
if "%ERRORLEVEL%"=="3" exit /b 0
timeout /t 10 /nobreak >nul
goto run