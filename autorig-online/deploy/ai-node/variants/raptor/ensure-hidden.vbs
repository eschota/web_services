' Runs ensure.ps1 with no window. Used by the task "AutoRig Raptor AI Node".
CreateObject("WScript.Shell").Run "powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File ""D:\AI\ai-node\ensure.ps1""", 0, True
