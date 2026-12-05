' Runs ensure.ps1 with no window at all (games run on this PC). Used by the task "AutoRig 4090 AI Node".
CreateObject("WScript.Shell").Run "powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File ""C:\ProgramData\AutoRig\ai-node\ensure.ps1""", 0, True
