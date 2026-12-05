' Runs ensure.ps1 with no window. Used by the task "AutoRig F12 AI Node".
CreateObject("WScript.Shell").Run "powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File ""C:\ProgramData\AutoRig\ai-node\ensure.ps1""", 0, True
