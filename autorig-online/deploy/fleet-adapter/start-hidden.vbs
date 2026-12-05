' Runs start.ps1 with no window at all: a "-WindowStyle Hidden" PowerShell still flashes a console
' for a moment, which steals focus from a fullscreen game. Used by the task "AutoRig 4090 3D Adapter".
CreateObject("WScript.Shell").Run "powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File ""C:\AI\HY3D2\fleet-adapter\start.ps1""", 0, True
