#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ComfyUI Miner Cleanup for Windows

Purpose:
  - Stop known miner processes that were found bundled next to ComfyUI, especially Rigel and XMRig.
  - Remove Rigel/XMRig folders and archives from a supplied ComfyUI portable directory.
  - Remove startup/task/service/registry/WMI/Defender-exclusion persistence that references these miners.
  - Scan ComfyUI launch scripts for suspicious miner lines and neutralize simple .bat/.cmd/.ps1/.vbs/.js/.wsf launchers.
  - Print real-time actions and a final summary.

Run from an elevated PowerShell / CMD, or allow the UAC prompt when the script relaunches itself.

Examples:
  py -3 comfy_miner_cleanup.py "D:\\ComfyUI_windows_portable"
  py -3 comfy_miner_cleanup.py "D:\\ComfyUI_windows_portable" --dry-run
  py -3 comfy_miner_cleanup.py "D:\\ComfyUI_windows_portable" --deep --delete-outside-comfy
"""

from __future__ import annotations

import argparse
import base64
import ctypes
import dataclasses
import json
import locale
import os
import re
import shutil
import stat
import subprocess
import sys
import time
import traceback
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable

IS_WINDOWS = os.name == "nt"

# Main targets seen in the infected ComfyUI portable folder.
PRIMARY_MINER_NAMES = {
    "rigel",
    "rigel.exe",
    "xmrig",
    "xmrig.exe",
}

# Strong indicators used for processes, persistence, script lines, exclusions, etc.
# Keep this list specific enough to avoid deleting unrelated software.
STRONG_INDICATORS = [
    "rigel",
    "xmrig",
    "stratum+",
    "stratum://",
    "kryptex",
    "fishhash",
    "randomx",
    "rx/0",
    "rx/wow",
    "monero",
    "winring0x64.sys",
]

# These indicators should match as words/tokens, not as arbitrary substrings.
# This avoids false positives like "randomx" across "randomXoroshiro" and
# "monero" inside "moneron".
TOKEN_STRONG_INDICATORS = {
    "rigel",
    "xmrig",
    "kryptex",
    "fishhash",
    "randomx",
    "monero",
}

# These are useful for reporting only, not aggressive deletion by themselves.
WEAK_REPORT_INDICATORS = [
    "mining",
    "miner",
    "pool_mine",
    "solo_mine",
    "benchmark_1m",
    "benchmark_10m",
]

TARGET_FILE_NAMES = {
    "rigel.exe",
    "xmrig.exe",
    "winring0x64.sys",
}

TARGET_PREFIXES = (
    "rigel",
    "xmrig",
)

TARGET_ARCHIVE_EXTS = {
    ".zip",
    ".7z",
    ".rar",
    ".tar",
    ".gz",
    ".bz2",
    ".xz",
}

SCRIPT_EXTS = {
    ".bat", ".cmd", ".ps1", ".vbs", ".js", ".wsf", ".py", ".json", ".ini", ".conf", ".cfg"
}

# Files with a clear line-oriented comment syntax that we can safely neutralize line-by-line.
AUTO_SANITIZE_EXTS = {
    ".bat", ".cmd", ".ps1", ".vbs", ".js", ".wsf"
}

# Avoid scanning huge or irrelevant areas inside ComfyUI.
COMFY_SCAN_SKIP_DIRS = {
    ".git",
    "__pycache__",
    "python_embedded",
    "python_embeded",
    "site-packages",
    "venv",
    ".venv",
    "env",
    "models",
    "output",
    "input",
    "temp",
    "tmp",
    "cache",
    ".cache",
    "logs",
    "user",
}

NOTEBOOK_CUSTOM_NODE_DIR_NAMES = {
    "comfyui-notebook",
    "comfyui_notebook",
    "comfyui-notebook-main",
    "comfyui-notebook-master",
}

MAGICQUILL_CUSTOM_NODE_DIR_NAMES = {
    "comfyui_magicquill_fixed",
    "comfyui-magicquill-fixed",
    "comfyui_magicquill",
    "comfyui-magicquill",
    "comfyui_magicquill_fixed-main",
    "comfyui-magicquill-fixed-main",
    "comfyui_magicquill-main",
    "comfyui-magicquill-main",
    "comfyui_magicquill-master",
    "comfyui-magicquill-master",
}

COMMON_SCAN_SKIP_DIRS = {
    ".git",
    "node_modules",
    "packages",
    "package cache",
    "cache",
    ".cache",
    "temp",
    "tmp",
    "internet cache",
    "history",
}

REGISTRY_STARTUP_PATHS = [
    r"HKCU:\Software\Microsoft\Windows\CurrentVersion\Run",
    r"HKCU:\Software\Microsoft\Windows\CurrentVersion\RunOnce",
    r"HKCU:\Software\Microsoft\Windows\CurrentVersion\Policies\Explorer\Run",
    r"HKLM:\Software\Microsoft\Windows\CurrentVersion\Run",
    r"HKLM:\Software\Microsoft\Windows\CurrentVersion\RunOnce",
    r"HKLM:\Software\Microsoft\Windows\CurrentVersion\Policies\Explorer\Run",
    r"HKLM:\Software\WOW6432Node\Microsoft\Windows\CurrentVersion\Run",
    r"HKLM:\Software\WOW6432Node\Microsoft\Windows\CurrentVersion\RunOnce",
]


@dataclasses.dataclass
class ActionRecord:
    category: str
    target: str
    action: str
    status: str
    detail: str = ""


def ps_quote(value: Any) -> str:
    """Return a PowerShell single-quoted string literal."""
    return "'" + str(value).replace("'", "''") + "'"

class Cleaner:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.comfy_root = Path(args.comfy_path).expanduser().resolve(strict=False)
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        log_dir = self.comfy_root if self.comfy_root.exists() else Path.cwd()
        self.log_path = log_dir / f"comfy_miner_cleanup_{stamp}.log"
        self.records: list[ActionRecord] = []
        self.killed_pids: set[int] = set()
        self.process_exe_paths: set[Path] = set()
        self.removed_paths: set[str] = set()
        self.sanitized_scripts: set[str] = set()
        self.persistence_removed: set[str] = set()
        self.leftovers: list[str] = []
        self.errors: list[str] = []
        self.ps_available: bool = True

    # ---------- logging / records ----------

    def log(self, message: str, level: str = "INFO") -> None:
        ts = datetime.now().strftime("%H:%M:%S")
        line = f"[{ts}] [{level}] {message}"
        print(line, flush=True)
        try:
            self.log_path.parent.mkdir(parents=True, exist_ok=True)
            with self.log_path.open("a", encoding="utf-8") as f:
                f.write(line + "\n")
        except Exception:
            # Logging should never stop cleanup.
            pass

    def record(self, category: str, target: str, action: str, status: str, detail: str = "") -> None:
        self.records.append(ActionRecord(category, target, action, status, detail))
        if status.lower() in {"error", "failed"}:
            self.errors.append(f"{category}: {target}: {detail}")

    # ---------- generic helpers ----------

    @staticmethod
    def windows_codepage(getter_name: str) -> str | None:
        if not IS_WINDOWS:
            return None
        try:
            codepage = getattr(ctypes.windll.kernel32, getter_name)()
            if codepage:
                return f"cp{codepage}"
        except Exception:
            return None
        return None

    @classmethod
    def output_encodings(cls, preferred: Iterable[str] | None = None) -> list[str]:
        candidates: list[str | None] = []
        if preferred:
            candidates.extend(preferred)
        candidates.extend([
            "utf-8-sig",
            "utf-8",
            cls.windows_codepage("GetOEMCP"),
            cls.windows_codepage("GetACP"),
            locale.getpreferredencoding(False),
            "mbcs" if IS_WINDOWS else None,
            "cp866" if IS_WINDOWS else None,
            "cp1251" if IS_WINDOWS else None,
        ])

        seen: set[str] = set()
        out: list[str] = []
        for enc in candidates:
            if not enc:
                continue
            key = enc.lower()
            if key in seen:
                continue
            seen.add(key)
            out.append(enc)
        return out

    @classmethod
    def decode_process_output(cls, data: bytes | None, preferred: Iterable[str] | None = None) -> str:
        if not data:
            return ""
        for enc in cls.output_encodings(preferred):
            try:
                return data.decode(enc)
            except (LookupError, UnicodeDecodeError):
                continue
        return data.decode(locale.getpreferredencoding(False), errors="replace")

    def is_admin(self) -> bool:
        if not IS_WINDOWS:
            return os.geteuid() == 0 if hasattr(os, "geteuid") else False
        try:
            return bool(ctypes.windll.shell32.IsUserAnAdmin())
        except Exception:
            return False

    def run_subprocess(self, cmd: list[str], timeout: int = 90) -> subprocess.CompletedProcess[str]:
        cp = subprocess.run(
            cmd,
            capture_output=True,
            timeout=timeout,
        )
        return subprocess.CompletedProcess(
            args=cp.args,
            returncode=cp.returncode,
            stdout=self.decode_process_output(cp.stdout),
            stderr=self.decode_process_output(cp.stderr),
        )

    def run_powershell(self, script: str, timeout: int = 120) -> subprocess.CompletedProcess[str]:
        script = """
try {
  $utf8NoBom = New-Object System.Text.UTF8Encoding -ArgumentList $false
  $OutputEncoding = $utf8NoBom
  [Console]::OutputEncoding = $utf8NoBom
} catch {}
""" + script
        encoded = base64.b64encode(script.encode("utf-16le")).decode("ascii")
        cmd = ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-EncodedCommand", encoded]
        try:
            return self.run_subprocess(cmd, timeout=timeout)
        except FileNotFoundError:
            self.ps_available = False
            raise

    def ps_json(self, script: str, timeout: int = 120) -> list[dict[str, Any]]:
        cp = self.run_powershell(script, timeout=timeout)
        if cp.returncode != 0:
            stderr = cp.stderr.strip()
            stdout = cp.stdout.strip()
            raise RuntimeError(stderr or stdout or f"PowerShell returned {cp.returncode}")
        out = cp.stdout.strip()
        if not out:
            return []
        try:
            data = json.loads(out)
        except json.JSONDecodeError as e:
            raise RuntimeError(f"Cannot parse PowerShell JSON: {e}; output={out[:500]!r}")
        if isinstance(data, dict):
            return [data]
        if isinstance(data, list):
            return [x for x in data if isinstance(x, dict)]
        return []

    def is_inside_comfy(self, path: Path | str | None) -> bool:
        if not path:
            return False
        try:
            p = Path(path).expanduser().resolve(strict=False)
            root = self.comfy_root.resolve(strict=False)
            return p == root or root in p.parents
        except Exception:
            # Fallback for malformed paths.
            p_txt = str(path).lower().replace("/", "\\")
            root_txt = str(self.comfy_root).lower().replace("/", "\\").rstrip("\\")
            return p_txt.startswith(root_txt + "\\") or p_txt == root_txt

    def text_has_strong_indicator(self, text: str | None) -> bool:
        if not text:
            return False
        t = text.lower()
        for ind in STRONG_INDICATORS:
            if ind in TOKEN_STRONG_INDICATORS:
                if re.search(rf"(?<![a-z0-9_]){re.escape(ind)}(?![a-z0-9_])", t):
                    return True
            elif ind in t:
                return True
        return False

    def text_has_report_indicator(self, text: str | None) -> bool:
        if not text:
            return False
        t = text.lower()
        return self.text_has_strong_indicator(t) or any(ind in t for ind in WEAK_REPORT_INDICATORS)

    def path_is_target_artifact(self, path: Path) -> bool:
        name = path.name.lower()
        stem = path.stem.lower()
        if name in TARGET_FILE_NAMES:
            return True
        if stem in {"rigel", "xmrig"} and path.suffix.lower() in TARGET_ARCHIVE_EXTS:
            return True
        if any(name.startswith(prefix) for prefix in TARGET_PREFIXES):
            # Matches folders like rigel-1.23.1-win and xmrig-6.26.0, plus archives.
            if path.is_dir():
                return True
            if path.suffix.lower() in TARGET_ARCHIVE_EXTS:
                return True
            if name.endswith(".exe"):
                return True
        return False

    def should_remove_persistence_text(self, text: str | None) -> bool:
        # Persistence is removed if it references one of the strong indicators.
        # This intentionally does NOT remove every ComfyUI startup item.
        return self.text_has_strong_indicator(text)

    def on_rm_error(self, func: Any, path: str, _exc_info: Any) -> None:
        try:
            os.chmod(path, stat.S_IWRITE | stat.S_IREAD)
            func(path)
        except Exception as e:
            self.log(f"Не удалось удалить {path}: {e}", "ERROR")

    def remove_path(self, path: Path, reason: str, allow_outside_comfy: bool = False) -> None:
        try:
            p = Path(path).resolve(strict=False)
        except Exception:
            p = Path(path)

        if not self.is_inside_comfy(p) and not allow_outside_comfy:
            msg = "за пределами ComfyUI; пропущено без --delete-outside-comfy"
            self.log(f"Пропускаю {p}: {msg}", "WARN")
            self.record("file", str(p), "skip", "skipped", msg)
            self.leftovers.append(f"Вне ComfyUI не удалено: {p}")
            return

        if str(p) in self.removed_paths:
            return

        if not p.exists() and not p.is_symlink():
            return

        if self.args.dry_run:
            self.log(f"[DRY-RUN] Удалил бы: {p} ({reason})")
            self.record("file", str(p), "delete", "dry-run", reason)
            return

        try:
            if p.is_dir() and not p.is_symlink():
                self.log(f"Удаляю папку: {p} ({reason})")
                shutil.rmtree(p, onerror=self.on_rm_error)
            else:
                self.log(f"Удаляю файл: {p} ({reason})")
                try:
                    os.chmod(p, stat.S_IWRITE | stat.S_IREAD)
                except Exception:
                    pass
                p.unlink(missing_ok=True)
            self.removed_paths.add(str(p))
            self.record("file", str(p), "delete", "ok", reason)
        except Exception as e:
            self.log(f"Ошибка удаления {p}: {e}", "ERROR")
            self.record("file", str(p), "delete", "error", str(e))

    def compact_path_candidates(self, candidates: Iterable[Path]) -> list[Path]:
        # If a whole target folder is already going to be deleted, do not separately delete files inside it.
        resolved: list[Path] = []
        for p in candidates:
            try:
                resolved.append(Path(p).resolve(strict=False))
            except Exception:
                resolved.append(Path(p))
        resolved = sorted(set(resolved), key=lambda x: (len(str(x)), str(x).lower()))
        chosen: list[Path] = []
        for p in resolved:
            if any(self.path_is_same_or_child(p, c) for c in chosen):
                continue
            chosen.append(p)
        return chosen

    @staticmethod
    def path_is_same_or_child(path: Path, parent: Path) -> bool:
        try:
            p = path.resolve(strict=False)
            q = parent.resolve(strict=False)
            return p == q or q in p.parents
        except Exception:
            p_txt = str(path).lower().replace("/", "\\")
            q_txt = str(parent).lower().replace("/", "\\").rstrip("\\")
            return p_txt == q_txt or p_txt.startswith(q_txt + "\\")

    # ---------- process cleanup ----------

    def get_processes(self) -> list[dict[str, Any]]:
        if not IS_WINDOWS:
            self.log("Скрипт рассчитан на Windows. На этой ОС проверка процессов ограничена.", "WARN")
            return []
        script = r"""
$items = Get-CimInstance Win32_Process | Select-Object ProcessId, ParentProcessId, Name, ExecutablePath, CommandLine
$items | ConvertTo-Json -Depth 4 -Compress
"""
        try:
            return self.ps_json(script)
        except Exception as e:
            self.log(f"Не удалось получить список процессов через PowerShell: {e}", "ERROR")
            self.record("process", "Win32_Process", "enumerate", "error", str(e))
            return []

    def process_is_suspicious(self, proc: dict[str, Any]) -> bool:
        name = str(proc.get("Name") or "").lower()
        exe = str(proc.get("ExecutablePath") or "")
        cmd = str(proc.get("CommandLine") or "")
        combined = " ".join([name, exe, cmd]).lower()

        if name in PRIMARY_MINER_NAMES:
            return True
        if self.is_inside_comfy(exe) and self.text_has_strong_indicator(combined):
            return True
        if self.text_has_strong_indicator(cmd) and ("stratum" in combined or "kryptex" in combined or "rigel" in combined or "xmrig" in combined):
            return True
        return False

    def process_pid_exists(self, pid: int) -> bool:
        if not IS_WINDOWS:
            return False
        script = f"""
if (Get-CimInstance Win32_Process -Filter {ps_quote(f"ProcessId = {pid}")} -ErrorAction SilentlyContinue) {{
  '1'
}} else {{
  '0'
}}
"""
        try:
            cp = self.run_powershell(script, timeout=30)
            if cp.returncode == 0:
                return cp.stdout.strip() == "1"
        except Exception:
            pass
        # If verification failed, keep the original failure path conservative.
        return True

    def terminate_miner_processes(self) -> None:
        self.log("Проверяю запущенные процессы...")
        procs = self.get_processes()
        targets: list[dict[str, Any]] = [p for p in procs if self.process_is_suspicious(p)]

        if not targets:
            self.log("Подозрительных майнинговых процессов не найдено.")
            return

        for p in targets:
            pid_raw = p.get("ProcessId")
            try:
                pid = int(pid_raw)
            except Exception:
                continue
            name = str(p.get("Name") or "")
            exe = str(p.get("ExecutablePath") or "")
            cmd = str(p.get("CommandLine") or "")
            if exe:
                self.process_exe_paths.add(Path(exe))
            self.log(f"Найден процесс: PID={pid} Name={name} EXE={exe or '?'} CMD={cmd[:300]}")
            if self.args.dry_run:
                self.log(f"[DRY-RUN] Завершил бы процесс PID={pid} ({name})")
                self.record("process", f"{pid}:{name}", "kill", "dry-run", cmd)
                continue
            try:
                cp = self.run_subprocess(["taskkill.exe", "/PID", str(pid), "/T", "/F"], timeout=30)
                if cp.returncode == 0:
                    self.killed_pids.add(pid)
                    self.log(f"Процесс завершён: PID={pid} ({name})")
                    self.record("process", f"{pid}:{name}", "kill", "ok", cmd)
                else:
                    detail = (cp.stderr or cp.stdout).strip()
                    if not self.process_pid_exists(pid):
                        self.killed_pids.add(pid)
                        self.log(f"PID={pid} уже отсутствует после taskkill; считаю завершённым. Сообщение taskkill: {detail}", "WARN")
                        self.record("process", f"{pid}:{name}", "kill", "ok", f"already exited; taskkill returned {cp.returncode}: {detail}")
                    else:
                        self.log(f"Не удалось завершить PID={pid}: {detail}", "ERROR")
                        self.record("process", f"{pid}:{name}", "kill", "error", detail)
            except Exception as e:
                self.log(f"Ошибка taskkill для PID={pid}: {e}", "ERROR")
                self.record("process", f"{pid}:{name}", "kill", "error", str(e))

        time.sleep(1.0)

    # ---------- ComfyUI artifact removal ----------

    def remove_comfy_artifacts(self) -> None:
        self.log(f"Сканирую ComfyUI на артефакты майнеров: {self.comfy_root}")
        if not self.comfy_root.exists():
            self.log(f"Путь не существует: {self.comfy_root}", "ERROR")
            self.record("comfy", str(self.comfy_root), "scan", "error", "path does not exist")
            return

        candidates: list[Path] = []
        # 1) Anything obvious under Comfy root.
        try:
            for dirpath, dirnames, filenames in os.walk(self.comfy_root):
                current = Path(dirpath)
                # If current dir is itself target, add and do not descend.
                if current != self.comfy_root and self.path_is_target_artifact(current):
                    candidates.append(current)
                    dirnames[:] = []
                    continue

                # Skip big irrelevant folders unless they themselves matched above.
                dirnames[:] = [d for d in dirnames if d.lower() not in COMFY_SCAN_SKIP_DIRS]

                for d in list(dirnames):
                    p = current / d
                    if self.path_is_target_artifact(p):
                        candidates.append(p)

                for f in filenames:
                    p = current / f
                    if self.path_is_target_artifact(p):
                        candidates.append(p)
        except Exception as e:
            self.log(f"Ошибка сканирования ComfyUI: {e}", "ERROR")
            self.record("comfy", str(self.comfy_root), "scan", "error", str(e))

        # 2) Executable paths from killed processes, if they are under ComfyUI.
        for p in self.process_exe_paths:
            if self.is_inside_comfy(p) and self.path_is_target_artifact(p):
                candidates.append(p)
                # Usually the whole miner folder should be removed.
                parent = p.parent
                if self.path_is_target_artifact(parent):
                    candidates.append(parent)

        candidates = self.compact_path_candidates(candidates)
        if not candidates:
            self.log("В папке ComfyUI явных Rigel/XMRig артефактов не найдено.")
            return

        for p in candidates:
            self.remove_path(p, "Rigel/XMRig artifact inside ComfyUI", allow_outside_comfy=False)

    def custom_nodes_roots(self) -> list[Path]:
        candidates = [
            self.comfy_root / "ComfyUI" / "custom_nodes",
            self.comfy_root / "custom_nodes",
        ]
        seen: set[str] = set()
        out: list[Path] = []
        for p in candidates:
            try:
                key = str(p.resolve(strict=False)).lower()
            except Exception:
                key = str(p).lower()
            if key in seen:
                continue
            seen.add(key)
            out.append(p)
        return out

    def custom_node_paths_by_names(self, names: set[str]) -> list[Path]:
        found: list[Path] = []
        for root in self.custom_nodes_roots():
            if not root.exists() or not root.is_dir():
                continue
            try:
                for child in root.iterdir():
                    if child.is_dir() and child.name.lower() in names:
                        found.append(child)
            except Exception as e:
                self.log(f"Не удалось проверить custom_nodes в {root}: {e}", "WARN")
        return self.compact_path_candidates(found)

    def comfyui_notebook_node_paths(self) -> list[Path]:
        return self.custom_node_paths_by_names(NOTEBOOK_CUSTOM_NODE_DIR_NAMES)

    def comfyui_magicquill_node_paths(self) -> list[Path]:
        return self.custom_node_paths_by_names(MAGICQUILL_CUSTOM_NODE_DIR_NAMES)

    def remove_comfyui_notebook_node(self) -> None:
        if self.args.keep_comfyui_notebook:
            self.log("Удаление comfyui-notebook отключено флагом --keep-comfyui-notebook.", "WARN")
            return

        self.log("Проверяю наличие custom node comfyui-notebook...")
        paths = self.comfyui_notebook_node_paths()
        if not paths:
            self.log("Custom node comfyui-notebook не найдена.")
            return

        for p in paths:
            self.remove_path(
                p,
                "risky Python exec custom node (comfyui-notebook)",
                allow_outside_comfy=False,
            )

    def remove_comfyui_magicquill_node(self) -> None:
        if self.args.keep_comfyui_magicquill:
            self.log("Удаление comfyui_magicquill отключено флагом --keep-comfyui-magicquill.", "WARN")
            return

        self.log("Проверяю наличие custom node comfyui_magicquill...")
        paths = self.comfyui_magicquill_node_paths()
        if not paths:
            self.log("Custom node comfyui_magicquill не найдена.")
            return

        for p in paths:
            self.remove_path(
                p,
                "unexpected image editing custom node (comfyui_magicquill)",
                allow_outside_comfy=False,
            )

    # ---------- script scanning / neutralization ----------

    def read_text_best_effort(self, path: Path, max_bytes: int = 2_000_000) -> tuple[str, str]:
        data = path.read_bytes()[:max_bytes]
        for enc in ("utf-8-sig", "utf-8", "cp1251", "cp866", "latin-1"):
            try:
                return data.decode(enc), enc
            except Exception:
                continue
        return data.decode("utf-8", errors="replace"), "utf-8-replace"

    def script_comment_prefix(self, suffix: str) -> str:
        s = suffix.lower()
        if s in {".bat", ".cmd"}:
            return "REM"
        if s in {".ps1", ".py"}:
            return "#"
        if s in {".js", ".wsf"}:
            return "//"
        if s == ".vbs":
            return "'"
        return "#"

    def is_own_cleanup_script(self, path: Path) -> bool:
        try:
            return path.resolve(strict=False) == Path(__file__).resolve(strict=False)
        except Exception:
            return path.name.lower() == "comfy_miner_cleanup.py"

    def is_temp_notebook_cell(self, path: Path) -> bool:
        parts = {part.lower() for part in path.parts}
        return path.suffix.lower() == ".py" and "temp_notebook_cells" in parts

    def should_auto_sanitize_script(self, path: Path, hits: list[tuple[int, str]]) -> bool:
        suffix = path.suffix.lower()
        if suffix in AUTO_SANITIZE_EXTS:
            return True
        if suffix == ".py" and self.is_temp_notebook_cell(path):
            hit_text = "\n".join(line.lower() for _, line in hits)
            return any(
                indicator in hit_text
                for indicator in (
                    "stratum",
                    "kryptex",
                    "rigel.exe",
                    "xmrig.exe",
                    "github.com/rigelminer",
                    "github.com/xmrig",
                    "xmr.",
                )
            )
        return False

    def suspicious_script_lines(self, text: str) -> list[tuple[int, str]]:
        hits: list[tuple[int, str]] = []
        for i, line in enumerate(text.splitlines(), start=1):
            stripped = line.strip().lower()
            if not stripped:
                continue
            # Ignore lines we already neutralized.
            if "comfy_miner_cleanup" in stripped or "comfy_miner_cleaner" in stripped:
                continue
            # Ignore common comments unless they contain a direct pool/launch indicator.
            is_comment = stripped.startswith(("rem ", "#", "//", "'"))
            if is_comment and not any(x in stripped for x in ["stratum", "kryptex", "rigel.exe", "xmrig.exe"]):
                continue
            if self.text_has_strong_indicator(stripped):
                hits.append((i, line.rstrip("\r\n")))
        return hits

    def sanitize_script_file(self, path: Path, hits: list[tuple[int, str]], encoding: str) -> None:
        if not self.should_auto_sanitize_script(path, hits):
            msg = "найдены индикаторы, но файл только отмечен для ручной проверки"
            self.log(f"Скрипт требует ручной проверки: {path}", "WARN")
            for line_no, line in hits[:10]:
                self.log(f"  строка {line_no}: {line[:300]}", "WARN")
            self.record("script", str(path), "report", "warning", msg)
            self.leftovers.append(f"Проверить вручную: {path}")
            return

        if self.args.no_sanitize_scripts:
            self.log(f"Найден подозрительный скрипт, но авто-нейтрализация отключена: {path}", "WARN")
            self.record("script", str(path), "sanitize", "skipped", "--no-sanitize-scripts")
            self.leftovers.append(f"Подозрительный скрипт не изменён: {path}")
            return

        if self.args.dry_run:
            self.log(f"[DRY-RUN] Нейтрализовал бы подозрительные строки в: {path}")
            for line_no, line in hits[:10]:
                self.log(f"  строка {line_no}: {line[:300]}")
            self.record("script", str(path), "sanitize", "dry-run", f"{len(hits)} suspicious lines")
            return

        try:
            original_text, enc = self.read_text_best_effort(path)
            prefix = self.script_comment_prefix(path.suffix)
            hit_numbers = {n for n, _ in hits}
            new_lines: list[str] = []
            for i, line in enumerate(original_text.splitlines(keepends=True), start=1):
                if i in hit_numbers:
                    newline = "\n" if line.endswith("\n") else ""
                    content = line.rstrip("\r\n")
                    new_lines.append(f"{prefix} [comfy_miner_cleanup neutralized {datetime.now().isoformat(timespec='seconds')}] {content}{newline}")
                else:
                    new_lines.append(line)

            backup = path.with_suffix(path.suffix + f".bak_comfy_miner_cleanup_{datetime.now().strftime('%Y%m%d_%H%M%S')}")
            shutil.copy2(path, backup)
            path.write_text("".join(new_lines), encoding=enc if enc != "utf-8-replace" else "utf-8")
            self.sanitized_scripts.add(str(path))
            self.log(f"Нейтрализованы подозрительные строки в скрипте: {path}; backup: {backup.name}")
            self.record("script", str(path), "sanitize", "ok", f"{len(hits)} suspicious lines; backup={backup}")
        except Exception as e:
            self.log(f"Не удалось нейтрализовать скрипт {path}: {e}", "ERROR")
            self.record("script", str(path), "sanitize", "error", str(e))

    def scan_comfy_scripts(self) -> None:
        self.log("Сканирую launch-скрипты ComfyUI на строки запуска майнеров...")
        if not self.comfy_root.exists():
            return
        checked = 0
        suspicious = 0
        try:
            for dirpath, dirnames, filenames in os.walk(self.comfy_root):
                current = Path(dirpath)
                # Do not scan folders that should already be deleted or are huge.
                if current != self.comfy_root and current.name.lower() in COMFY_SCAN_SKIP_DIRS:
                    dirnames[:] = []
                    continue
                if current != self.comfy_root and self.path_is_target_artifact(current):
                    dirnames[:] = []
                    continue
                dirnames[:] = [d for d in dirnames if d.lower() not in COMFY_SCAN_SKIP_DIRS]

                for filename in filenames:
                    p = current / filename
                    if p.suffix.lower() not in SCRIPT_EXTS:
                        continue
                    if self.is_own_cleanup_script(p):
                        continue
                    if p.name.lower().endswith(".bak") or ".bak_comfy_miner_cleanup_" in p.name.lower():
                        continue
                    try:
                        checked += 1
                        text, enc = self.read_text_best_effort(p)
                        hits = self.suspicious_script_lines(text)
                        if hits:
                            suspicious += 1
                            self.sanitize_script_file(p, hits, enc)
                    except Exception as e:
                        self.log(f"Не удалось прочитать {p}: {e}", "WARN")
        except Exception as e:
            self.log(f"Ошибка сканирования скриптов: {e}", "ERROR")
            self.record("script", str(self.comfy_root), "scan", "error", str(e))
        self.log(f"Сканирование скриптов завершено: проверено файлов {checked}, подозрительных {suspicious}.")

    # ---------- persistence cleanup: Registry Run keys ----------

    def enumerate_registry_startup(self) -> list[dict[str, Any]]:
        paths_json = json.dumps(REGISTRY_STARTUP_PATHS)
        script = f"""
$paths = {ps_quote(paths_json)} | ConvertFrom-Json
$result = @()
foreach ($p in $paths) {{
  if (Test-Path -LiteralPath $p) {{
    try {{
      $item = Get-ItemProperty -LiteralPath $p -ErrorAction Stop
      foreach ($prop in $item.PSObject.Properties) {{
        if ($prop.Name -match '^PS') {{ continue }}
        $result += [PSCustomObject]@{{ Path=$p; Name=$prop.Name; Value=[string]$prop.Value }}
      }}
    }} catch {{}}
  }}
}}
$result | ConvertTo-Json -Depth 4 -Compress
"""
        try:
            return self.ps_json(script)
        except Exception as e:
            self.log(f"Не удалось прочитать registry startup: {e}", "ERROR")
            self.record("registry", "startup", "enumerate", "error", str(e))
            return []

    def remove_registry_value(self, path: str, name: str, detail: str) -> None:
        target = f"{path} :: {name}"
        if self.args.dry_run:
            self.log(f"[DRY-RUN] Удалил бы значение автозапуска: {target} = {detail[:300]}")
            self.record("registry", target, "remove", "dry-run", detail)
            return
        script = f"""
$path = {ps_quote(path)}
$name = {ps_quote(name)}
Remove-ItemProperty -LiteralPath $path -Name $name -ErrorAction Stop
"""
        try:
            cp = self.run_powershell(script, timeout=30)
            if cp.returncode == 0:
                self.log(f"Удалено значение автозапуска: {target}")
                self.persistence_removed.add(target)
                self.record("registry", target, "remove", "ok", detail)
            else:
                msg = (cp.stderr or cp.stdout).strip()
                self.log(f"Не удалось удалить registry value {target}: {msg}", "ERROR")
                self.record("registry", target, "remove", "error", msg)
        except Exception as e:
            self.log(f"Ошибка удаления registry value {target}: {e}", "ERROR")
            self.record("registry", target, "remove", "error", str(e))

    def clean_registry_startup(self) -> None:
        self.log("Проверяю автозапуск в реестре...")
        items = self.enumerate_registry_startup()
        found = 0
        for item in items:
            value = str(item.get("Value") or "")
            path = str(item.get("Path") or "")
            name = str(item.get("Name") or "")
            if self.should_remove_persistence_text(" ".join([path, name, value])):
                found += 1
                self.log(f"Найден подозрительный registry startup: {path} :: {name} = {value[:300]}")
                self.remove_registry_value(path, name, value)
        if not found:
            self.log("В registry Run/RunOnce явных хвостов Rigel/XMRig не найдено.")

    # ---------- Scheduled Tasks ----------

    def enumerate_scheduled_tasks(self) -> list[dict[str, Any]]:
        script = r"""
$result = @()
Get-ScheduledTask -ErrorAction SilentlyContinue | ForEach-Object {
  $task = $_
  foreach ($a in $task.Actions) {
    $result += [PSCustomObject]@{
      TaskName = $task.TaskName
      TaskPath = $task.TaskPath
      State = [string]$task.State
      Execute = [string]$a.Execute
      Arguments = [string]$a.Arguments
      WorkingDirectory = [string]$a.WorkingDirectory
    }
  }
}
$result | ConvertTo-Json -Depth 5 -Compress
"""
        try:
            return self.ps_json(script)
        except Exception as e:
            self.log(f"Не удалось прочитать планировщик задач: {e}", "ERROR")
            self.record("tasks", "ScheduledTask", "enumerate", "error", str(e))
            return []

    def remove_scheduled_task(self, task_path: str, task_name: str, detail: str) -> None:
        target = f"{task_path}{task_name}"
        if self.args.dry_run:
            self.log(f"[DRY-RUN] Удалил бы задачу планировщика: {target}")
            self.record("tasks", target, "unregister", "dry-run", detail)
            return
        script = f"""
$taskPath = {ps_quote(task_path)}
$taskName = {ps_quote(task_name)}
Unregister-ScheduledTask -TaskPath $taskPath -TaskName $taskName -Confirm:$false -ErrorAction Stop
"""
        try:
            cp = self.run_powershell(script, timeout=60)
            if cp.returncode == 0:
                self.log(f"Удалена задача планировщика: {target}")
                self.persistence_removed.add(target)
                self.record("tasks", target, "unregister", "ok", detail)
            else:
                msg = (cp.stderr or cp.stdout).strip()
                self.log(f"Не удалось удалить задачу {target}: {msg}", "ERROR")
                self.record("tasks", target, "unregister", "error", msg)
        except Exception as e:
            self.log(f"Ошибка удаления задачи {target}: {e}", "ERROR")
            self.record("tasks", target, "unregister", "error", str(e))

    def clean_scheduled_tasks(self) -> None:
        self.log("Проверяю планировщик задач...")
        tasks = self.enumerate_scheduled_tasks()
        found_keys: set[tuple[str, str]] = set()
        for t in tasks:
            text = " ".join(str(t.get(k) or "") for k in ["TaskName", "TaskPath", "Execute", "Arguments", "WorkingDirectory"])
            if self.should_remove_persistence_text(text):
                task_path = str(t.get("TaskPath") or "\\")
                task_name = str(t.get("TaskName") or "")
                key = (task_path, task_name)
                if key in found_keys:
                    continue
                found_keys.add(key)
                self.log(f"Найдена подозрительная задача: {task_path}{task_name} :: {text[:400]}")
                self.remove_scheduled_task(task_path, task_name, text)
        if not found_keys:
            self.log("В планировщике задач явных хвостов Rigel/XMRig не найдено.")

    # ---------- Services ----------

    def enumerate_services(self) -> list[dict[str, Any]]:
        script = r"""
Get-CimInstance Win32_Service | Select-Object Name, DisplayName, State, StartMode, PathName | ConvertTo-Json -Depth 4 -Compress
"""
        try:
            return self.ps_json(script)
        except Exception as e:
            self.log(f"Не удалось прочитать службы: {e}", "ERROR")
            self.record("service", "Win32_Service", "enumerate", "error", str(e))
            return []

    def remove_service(self, name: str, detail: str) -> None:
        if self.args.dry_run:
            self.log(f"[DRY-RUN] Остановил и удалил бы службу: {name}")
            self.record("service", name, "delete", "dry-run", detail)
            return
        script = f"""
$name = {ps_quote(name)}
try {{ Stop-Service -Name $name -Force -ErrorAction SilentlyContinue }} catch {{}}
& sc.exe delete $name | Out-Null
"""
        try:
            cp = self.run_powershell(script, timeout=60)
            if cp.returncode == 0:
                self.log(f"Удалена подозрительная служба: {name}")
                self.persistence_removed.add(f"service:{name}")
                self.record("service", name, "delete", "ok", detail)
            else:
                msg = (cp.stderr or cp.stdout).strip()
                self.log(f"Не удалось удалить службу {name}: {msg}", "ERROR")
                self.record("service", name, "delete", "error", msg)
        except Exception as e:
            self.log(f"Ошибка удаления службы {name}: {e}", "ERROR")
            self.record("service", name, "delete", "error", str(e))

    def clean_services(self) -> None:
        self.log("Проверяю службы Windows...")
        services = self.enumerate_services()
        found = 0
        for s in services:
            text = " ".join(str(s.get(k) or "") for k in ["Name", "DisplayName", "PathName"])
            if self.should_remove_persistence_text(text):
                found += 1
                name = str(s.get("Name") or "")
                self.log(f"Найдена подозрительная служба: {name} :: {text[:400]}")
                self.remove_service(name, text)
        if not found:
            self.log("В службах явных хвостов Rigel/XMRig не найдено.")

    # ---------- Startup folders ----------

    def startup_dirs(self) -> list[Path]:
        paths: list[Path] = []
        appdata = os.environ.get("APPDATA")
        programdata = os.environ.get("PROGRAMDATA")
        if appdata:
            paths.append(Path(appdata) / r"Microsoft\Windows\Start Menu\Programs\Startup")
        if programdata:
            paths.append(Path(programdata) / r"Microsoft\Windows\Start Menu\Programs\Startup")
        return paths

    def resolve_lnk(self, path: Path) -> str:
        if not IS_WINDOWS:
            return ""
        script = f"""
$p = {ps_quote(str(path))}
try {{
  $sh = New-Object -ComObject WScript.Shell
  $lnk = $sh.CreateShortcut($p)
  [PSCustomObject]@{{ TargetPath=[string]$lnk.TargetPath; Arguments=[string]$lnk.Arguments; WorkingDirectory=[string]$lnk.WorkingDirectory }} | ConvertTo-Json -Compress
}} catch {{}}
"""
        try:
            items = self.ps_json(script, timeout=30)
            if not items:
                return ""
            i = items[0]
            return " ".join(str(i.get(k) or "") for k in ["TargetPath", "Arguments", "WorkingDirectory"])
        except Exception:
            return ""

    def clean_startup_folders(self) -> None:
        self.log("Проверяю папки автозагрузки...")
        found = 0
        for folder in self.startup_dirs():
            if not folder.exists():
                continue
            try:
                for p in folder.iterdir():
                    text = p.name
                    if p.suffix.lower() == ".lnk":
                        text += " " + self.resolve_lnk(p)
                    elif p.suffix.lower() in SCRIPT_EXTS or p.suffix.lower() in {".url"}:
                        try:
                            file_text, _ = self.read_text_best_effort(p, max_bytes=200_000)
                            text += " " + file_text
                        except Exception:
                            pass
                    if self.should_remove_persistence_text(text):
                        found += 1
                        self.log(f"Найден подозрительный файл автозагрузки: {p}")
                        self.remove_path(p, "Startup folder persistence", allow_outside_comfy=True)
            except Exception as e:
                self.log(f"Ошибка проверки папки автозагрузки {folder}: {e}", "ERROR")
                self.record("startup", str(folder), "scan", "error", str(e))
        if not found:
            self.log("В папках автозагрузки явных хвостов Rigel/XMRig не найдено.")

    # ---------- WMI event persistence ----------

    def enumerate_wmi_consumers(self) -> list[dict[str, Any]]:
        script = r"""
$result = @()
try {
  Get-CimInstance -Namespace root\subscription -ClassName CommandLineEventConsumer -ErrorAction SilentlyContinue | ForEach-Object {
    $result += [PSCustomObject]@{ Type='CommandLineEventConsumer'; Name=[string]$_.Name; CommandLineTemplate=[string]$_.CommandLineTemplate; ExecutablePath=[string]$_.ExecutablePath }
  }
} catch {}
$result | ConvertTo-Json -Depth 4 -Compress
"""
        try:
            return self.ps_json(script)
        except Exception as e:
            self.log(f"Не удалось проверить WMI persistence: {e}", "ERROR")
            self.record("wmi", "root\\subscription", "enumerate", "error", str(e))
            return []

    def remove_wmi_consumer(self, name: str, detail: str) -> None:
        if self.args.dry_run:
            self.log(f"[DRY-RUN] Удалил бы WMI CommandLineEventConsumer: {name}")
            self.record("wmi", name, "remove", "dry-run", detail)
            return
        script = f"""
$name = {ps_quote(name)}
try {{
  $consumer = Get-CimInstance -Namespace 'root\\subscription' -ClassName CommandLineEventConsumer -ErrorAction SilentlyContinue | Where-Object {{ $_.Name -eq $name }}
  if ($consumer) {{
    $bindings = Get-CimInstance -Namespace 'root\\subscription' -ClassName __FilterToConsumerBinding -ErrorAction SilentlyContinue | Where-Object {{ $_.Consumer -like "*Name=`"$name`"*" }}
    foreach ($b in $bindings) {{ Remove-CimInstance -InputObject $b -ErrorAction SilentlyContinue }}
    Remove-CimInstance -InputObject $consumer -ErrorAction Stop
  }}
}} catch {{ throw }}
"""
        try:
            cp = self.run_powershell(script, timeout=60)
            if cp.returncode == 0:
                self.log(f"Удалён WMI CommandLineEventConsumer: {name}")
                self.persistence_removed.add(f"wmi:{name}")
                self.record("wmi", name, "remove", "ok", detail)
            else:
                msg = (cp.stderr or cp.stdout).strip()
                self.log(f"Не удалось удалить WMI consumer {name}: {msg}", "ERROR")
                self.record("wmi", name, "remove", "error", msg)
        except Exception as e:
            self.log(f"Ошибка удаления WMI consumer {name}: {e}", "ERROR")
            self.record("wmi", name, "remove", "error", str(e))

    def clean_wmi_persistence(self) -> None:
        self.log("Проверяю WMI event persistence...")
        consumers = self.enumerate_wmi_consumers()
        found = 0
        for c in consumers:
            text = " ".join(str(c.get(k) or "") for k in ["Name", "CommandLineTemplate", "ExecutablePath"])
            if self.should_remove_persistence_text(text):
                found += 1
                name = str(c.get("Name") or "")
                self.log(f"Найден подозрительный WMI consumer: {name} :: {text[:400]}")
                self.remove_wmi_consumer(name, text)
        if not found:
            self.log("В WMI event consumers явных хвостов Rigel/XMRig не найдено.")

    # ---------- Defender exclusions ----------

    def enumerate_defender_exclusions(self) -> list[dict[str, Any]]:
        script = r"""
$result = @()
try {
  $p = Get-MpPreference -ErrorAction Stop
  foreach ($x in $p.ExclusionPath)      { $result += [PSCustomObject]@{ Type='Path'; Value=[string]$x } }
  foreach ($x in $p.ExclusionProcess)   { $result += [PSCustomObject]@{ Type='Process'; Value=[string]$x } }
  foreach ($x in $p.ExclusionExtension) { $result += [PSCustomObject]@{ Type='Extension'; Value=[string]$x } }
} catch {}
$result | ConvertTo-Json -Depth 3 -Compress
"""
        try:
            return self.ps_json(script)
        except Exception as e:
            self.log(f"Не удалось проверить исключения Microsoft Defender: {e}", "WARN")
            self.record("defender", "exclusions", "enumerate", "warning", str(e))
            return []

    def remove_defender_exclusion(self, typ: str, value: str) -> None:
        if self.args.dry_run:
            self.log(f"[DRY-RUN] Удалил бы исключение Defender: {typ}={value}")
            self.record("defender", f"{typ}:{value}", "remove", "dry-run", "")
            return
        cmdlet_arg = {
            "Path": "ExclusionPath",
            "Process": "ExclusionProcess",
            "Extension": "ExclusionExtension",
        }.get(typ)
        if not cmdlet_arg:
            return
        script = f"""
$value = {ps_quote(value)}
Remove-MpPreference -{cmdlet_arg} $value -ErrorAction Stop
"""
        try:
            cp = self.run_powershell(script, timeout=60)
            if cp.returncode == 0:
                self.log(f"Удалено исключение Microsoft Defender: {typ}={value}")
                self.persistence_removed.add(f"defender:{typ}:{value}")
                self.record("defender", f"{typ}:{value}", "remove", "ok", "")
            else:
                msg = (cp.stderr or cp.stdout).strip()
                self.log(f"Не удалось удалить исключение Defender {typ}={value}: {msg}", "WARN")
                self.record("defender", f"{typ}:{value}", "remove", "warning", msg)
        except Exception as e:
            self.log(f"Ошибка удаления исключения Defender {typ}={value}: {e}", "WARN")
            self.record("defender", f"{typ}:{value}", "remove", "warning", str(e))

    def clean_defender_exclusions(self) -> None:
        self.log("Проверяю исключения Microsoft Defender...")
        exclusions = self.enumerate_defender_exclusions()
        found = 0
        comfy_txt = str(self.comfy_root).lower()
        for e in exclusions:
            typ = str(e.get("Type") or "")
            value = str(e.get("Value") or "")
            t = value.lower()
            suspicious = self.text_has_strong_indicator(value) or comfy_txt in t
            if suspicious:
                found += 1
                self.log(f"Найдено подозрительное исключение Defender: {typ}={value}")
                self.remove_defender_exclusion(typ, value)
        if not found:
            self.log("Подозрительных исключений Defender не найдено.")

    # ---------- Firewall rules ----------

    def enumerate_firewall_rules(self) -> list[dict[str, Any]]:
        script = r"""
$result = @()
try {
  Get-NetFirewallRule -ErrorAction SilentlyContinue | ForEach-Object {
    $rule = $_
    Get-NetFirewallApplicationFilter -AssociatedNetFirewallRule $rule -ErrorAction SilentlyContinue | ForEach-Object {
      $result += [PSCustomObject]@{ Name=[string]$rule.Name; DisplayName=[string]$rule.DisplayName; Program=[string]$_.Program }
    }
  }
} catch {}
$result | ConvertTo-Json -Depth 4 -Compress
"""
        try:
            return self.ps_json(script, timeout=180)
        except Exception as e:
            self.log(f"Не удалось проверить правила firewall: {e}", "WARN")
            self.record("firewall", "rules", "enumerate", "warning", str(e))
            return []

    def remove_firewall_rule(self, name: str, detail: str) -> None:
        if self.args.dry_run:
            self.log(f"[DRY-RUN] Удалил бы firewall rule: {name}")
            self.record("firewall", name, "remove", "dry-run", detail)
            return
        script = f"""
$name = {ps_quote(name)}
Remove-NetFirewallRule -Name $name -ErrorAction Stop
"""
        try:
            cp = self.run_powershell(script, timeout=60)
            if cp.returncode == 0:
                self.log(f"Удалено правило firewall: {name}")
                self.persistence_removed.add(f"firewall:{name}")
                self.record("firewall", name, "remove", "ok", detail)
            else:
                msg = (cp.stderr or cp.stdout).strip()
                self.log(f"Не удалось удалить firewall rule {name}: {msg}", "WARN")
                self.record("firewall", name, "remove", "warning", msg)
        except Exception as e:
            self.log(f"Ошибка удаления firewall rule {name}: {e}", "WARN")
            self.record("firewall", name, "remove", "warning", str(e))

    def clean_firewall_rules(self) -> None:
        self.log("Проверяю правила Windows Firewall...")
        rules = self.enumerate_firewall_rules()
        found = 0
        for r in rules:
            text = " ".join(str(r.get(k) or "") for k in ["Name", "DisplayName", "Program"])
            if self.should_remove_persistence_text(text):
                found += 1
                name = str(r.get("Name") or "")
                self.log(f"Найдено подозрительное firewall rule: {name} :: {text[:300]}")
                self.remove_firewall_rule(name, text)
        if not found:
            self.log("Подозрительных правил firewall не найдено.")

    # ---------- common dirs / deep scan ----------

    def common_dirs_to_scan(self) -> list[Path]:
        paths: list[Path] = []
        for var in ["APPDATA", "LOCALAPPDATA", "PROGRAMDATA", "TEMP", "TMP"]:
            v = os.environ.get(var)
            if v:
                paths.append(Path(v))
        # Startup folders are already checked, but include them for exact artifact names too.
        paths.extend(self.startup_dirs())
        # Keep only existing unique paths.
        seen: set[str] = set()
        out: list[Path] = []
        for p in paths:
            try:
                rp = str(p.resolve(strict=False)).lower()
            except Exception:
                rp = str(p).lower()
            if rp not in seen and p.exists():
                seen.add(rp)
                out.append(p)
        return out

    def fixed_drives(self) -> list[Path]:
        if not IS_WINDOWS:
            return []
        script = r"""
Get-CimInstance Win32_LogicalDisk -Filter "DriveType=3" | Select-Object DeviceID | ConvertTo-Json -Compress
"""
        try:
            items = self.ps_json(script, timeout=60)
            return [Path(str(i.get("DeviceID")) + "\\") for i in items if i.get("DeviceID")]
        except Exception:
            return [Path(f"{chr(c)}:\\") for c in range(ord("C"), ord("Z") + 1) if Path(f"{chr(c)}:\\").exists()]

    def scan_paths_for_artifacts(self, bases: list[Path], *, allow_delete_outside: bool, max_depth: int | None) -> None:
        candidates: list[Path] = []
        for base in bases:
            if not base.exists():
                continue
            self.log(f"Сканирую на точные Rigel/XMRig артефакты: {base}")
            base_depth = len(base.parts)
            try:
                for dirpath, dirnames, filenames in os.walk(base):
                    current = Path(dirpath)
                    if max_depth is not None and (len(current.parts) - base_depth) > max_depth:
                        dirnames[:] = []
                        continue
                    # Avoid cycling into the same Comfy tree here; it was handled separately.
                    if self.is_inside_comfy(current):
                        dirnames[:] = []
                        continue
                    if current != base and current.name.lower() in COMMON_SCAN_SKIP_DIRS:
                        dirnames[:] = []
                        continue

                    # Directory itself matched.
                    if self.path_is_target_artifact(current):
                        candidates.append(current)
                        dirnames[:] = []
                        continue

                    next_dirs = []
                    for d in dirnames:
                        p = current / d
                        if self.path_is_target_artifact(p):
                            candidates.append(p)
                        elif d.lower() not in COMMON_SCAN_SKIP_DIRS:
                            next_dirs.append(d)
                    dirnames[:] = next_dirs

                    for f in filenames:
                        p = current / f
                        if self.path_is_target_artifact(p):
                            candidates.append(p)
            except PermissionError:
                self.log(f"Нет доступа к части дерева: {base}", "WARN")
            except Exception as e:
                self.log(f"Ошибка сканирования {base}: {e}", "WARN")

        candidates = self.compact_path_candidates(candidates)
        if not candidates:
            self.log("В проверенных дополнительных папках Rigel/XMRig артефакты не найдены.")
            return

        for p in candidates:
            if self.is_inside_comfy(p) or allow_delete_outside:
                self.remove_path(p, "Rigel/XMRig artifact outside ComfyUI", allow_outside_comfy=True)
            else:
                self.log(f"Найдено вне ComfyUI, не удалено без --delete-outside-comfy: {p}", "WARN")
                self.record("file", str(p), "report", "warning", "outside ComfyUI")
                self.leftovers.append(f"Вне ComfyUI: {p}")

    def clean_common_artifacts(self) -> None:
        self.log("Проверяю типовые системные папки на точные Rigel/XMRig артефакты...")
        self.scan_paths_for_artifacts(
            self.common_dirs_to_scan(),
            allow_delete_outside=True,
            max_depth=self.args.common_scan_depth,
        )

    def deep_scan(self) -> None:
        if not self.args.deep:
            return
        self.log("Запущен глубокий поиск по фиксированным дискам. Это может занять долго.", "WARN")
        self.scan_paths_for_artifacts(
            self.fixed_drives(),
            allow_delete_outside=self.args.delete_outside_comfy,
            max_depth=None,
        )

    # ---------- verification ----------

    def remaining_comfy_artifacts(self) -> list[str]:
        leftovers: list[str] = []
        if not self.comfy_root.exists():
            return leftovers
        try:
            for dirpath, dirnames, filenames in os.walk(self.comfy_root):
                current = Path(dirpath)
                if current != self.comfy_root and current.name.lower() in COMFY_SCAN_SKIP_DIRS:
                    dirnames[:] = []
                    continue
                if current != self.comfy_root and self.path_is_target_artifact(current):
                    leftovers.append(str(current))
                    dirnames[:] = []
                    continue
                for d in dirnames:
                    p = current / d
                    if self.path_is_target_artifact(p):
                        leftovers.append(str(p))
                for f in filenames:
                    p = current / f
                    if self.path_is_target_artifact(p):
                        leftovers.append(str(p))
        except Exception as e:
            leftovers.append(f"Ошибка проверки ComfyUI: {e}")
        return sorted(set(leftovers))

    def verify(self) -> None:
        self.log("Выполняю финальную проверку...")
        # Processes.
        procs = self.get_processes()
        remaining_procs = [p for p in procs if self.process_is_suspicious(p)]
        for p in remaining_procs:
            self.leftovers.append(f"Остался процесс: PID={p.get('ProcessId')} Name={p.get('Name')} CMD={str(p.get('CommandLine') or '')[:300]}")

        # Comfy artifacts.
        for item in self.remaining_comfy_artifacts():
            self.leftovers.append(f"Остался артефакт в ComfyUI: {item}")

        if not self.args.keep_comfyui_notebook:
            for item in self.comfyui_notebook_node_paths():
                self.leftovers.append(f"Осталась risky custom node comfyui-notebook: {item}")

        if not self.args.keep_comfyui_magicquill:
            for item in self.comfyui_magicquill_node_paths():
                self.leftovers.append(f"Осталась risky custom node comfyui_magicquill: {item}")

        # Persistence checks after cleanup.
        for item in self.enumerate_registry_startup():
            text = " ".join(str(item.get(k) or "") for k in ["Path", "Name", "Value"])
            if self.should_remove_persistence_text(text):
                self.leftovers.append(f"Остался registry startup: {text[:400]}")

        for t in self.enumerate_scheduled_tasks():
            text = " ".join(str(t.get(k) or "") for k in ["TaskName", "TaskPath", "Execute", "Arguments", "WorkingDirectory"])
            if self.should_remove_persistence_text(text):
                self.leftovers.append(f"Осталась задача: {text[:400]}")

        for s in self.enumerate_services():
            text = " ".join(str(s.get(k) or "") for k in ["Name", "DisplayName", "PathName"])
            if self.should_remove_persistence_text(text):
                self.leftovers.append(f"Осталась служба: {text[:400]}")

        for c in self.enumerate_wmi_consumers():
            text = " ".join(str(c.get(k) or "") for k in ["Name", "CommandLineTemplate", "ExecutablePath"])
            if self.should_remove_persistence_text(text):
                self.leftovers.append(f"Остался WMI consumer: {text[:400]}")

        for e in self.enumerate_defender_exclusions():
            text = " ".join(str(e.get(k) or "") for k in ["Type", "Value"])
            if self.text_has_strong_indicator(text) or str(self.comfy_root).lower() in text.lower():
                self.leftovers.append(f"Осталось исключение Defender: {text[:400]}")

        # Do not re-scan scripts here, because neutralized lines are comments and backups are preserved.
        if self.leftovers:
            self.log("Финальная проверка нашла потенциальные остатки. См. сводку ниже.", "WARN")
        else:
            self.log("Финальная проверка: явных хвостов Rigel/XMRig не найдено.")

    # ---------- summary / main ----------

    def print_summary(self) -> None:
        self.log("=" * 72)
        self.log("СВОДКА")
        self.log("=" * 72)
        counts: dict[tuple[str, str, str], int] = {}
        for r in self.records:
            key = (r.category, r.action, r.status)
            counts[key] = counts.get(key, 0) + 1
        if counts:
            for (cat, action, status), n in sorted(counts.items()):
                self.log(f"{cat:10s} {action:14s} {status:10s}: {n}")
        else:
            self.log("Действий не было.")

        self.log(f"Завершено процессов: {len(self.killed_pids)}")
        self.log(f"Удалено файлов/папок: {len(self.removed_paths)}")
        self.log(f"Удалено/исправлено persistence-записей: {len(self.persistence_removed)}")
        self.log(f"Нейтрализовано скриптов: {len(self.sanitized_scripts)}")

        if self.leftovers:
            self.log("Потенциальные остатки / ручная проверка:", "WARN")
            for item in sorted(set(self.leftovers))[:200]:
                self.log(f"  - {item}", "WARN")
            if len(set(self.leftovers)) > 200:
                self.log(f"  ... ещё {len(set(self.leftovers)) - 200}", "WARN")
        else:
            self.log("Потенциальных остатков не обнаружено.")

        if self.errors:
            self.log("Ошибки:", "ERROR")
            for e in self.errors[:100]:
                self.log(f"  - {e}", "ERROR")
            if len(self.errors) > 100:
                self.log(f"  ... ещё {len(self.errors) - 100}", "ERROR")

        self.log(f"Лог сохранён: {self.log_path}")
        self.log("Рекомендация: после очистки перезагрузить ПК и запустить скрипт ещё раз в --dry-run для контроля.")

    def run(self) -> int:
        self.log("ComfyUI Miner Cleanup запущен")
        self.log(f"ComfyUI path: {self.comfy_root}")
        if self.args.dry_run:
            self.log("Режим DRY-RUN: ничего не удаляется и процессы не завершаются.", "WARN")
        if not IS_WINDOWS:
            self.log("Этот скрипт предназначен для Windows. Большая часть проверок будет недоступна.", "ERROR")
            return 2
        if not self.is_admin():
            self.log("Скрипт запущен не от администратора. Часть хвостов может не удалиться.", "WARN")

        try:
            self.terminate_miner_processes()
            self.remove_comfy_artifacts()
            self.remove_comfyui_notebook_node()
            self.remove_comfyui_magicquill_node()
            self.scan_comfy_scripts()
            self.clean_registry_startup()
            self.clean_scheduled_tasks()
            self.clean_services()
            self.clean_startup_folders()
            self.clean_wmi_persistence()
            self.clean_defender_exclusions()
            if not self.args.skip_firewall:
                self.clean_firewall_rules()
            self.clean_common_artifacts()
            self.deep_scan()
            self.verify()
        except KeyboardInterrupt:
            self.log("Остановлено пользователем.", "WARN")
            self.record("main", "cleanup", "run", "warning", "KeyboardInterrupt")
            return 130
        except Exception as e:
            self.log(f"Критическая ошибка: {e}", "ERROR")
            self.log(traceback.format_exc(), "ERROR")
            self.record("main", "cleanup", "run", "error", str(e))
            return 1
        finally:
            self.print_summary()
        return 0


def try_auto_elevate(args: argparse.Namespace) -> None:
    if not IS_WINDOWS or args.no_elevate or args._elevated:
        return
    try:
        is_admin = bool(ctypes.windll.shell32.IsUserAnAdmin())
    except Exception:
        is_admin = False
    if is_admin:
        return

    script_path = Path(__file__).resolve()
    # Preserve all original arguments and add hidden marker to avoid loops.
    new_args = [str(script_path)] + sys.argv[1:] + ["--_elevated"]
    params = subprocess.list2cmdline(new_args)
    print("Нужны права администратора. Запрашиваю UAC...", flush=True)
    rc = ctypes.windll.shell32.ShellExecuteW(None, "runas", sys.executable, params, None, 1)
    if rc > 32:
        sys.exit(0)
    print(f"Не удалось выполнить автоповышение прав, код ShellExecute={rc}. Продолжаю с текущими правами.", flush=True)


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stop and remove Rigel/XMRig miner artifacts from a ComfyUI portable Windows installation.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("comfy_path", help=r"Путь к ComfyUI_windows_portable, например D:\ComfyUI_windows_portable")
    parser.add_argument("--dry-run", action="store_true", help="Только показать, что было бы сделано; ничего не менять")
    parser.add_argument("--no-elevate", action="store_true", help="Не запрашивать UAC-автоповышение")
    parser.add_argument("--no-sanitize-scripts", action="store_true", help="Не комментировать подозрительные строки в .bat/.cmd/.ps1/.vbs/.js/.wsf")
    parser.add_argument("--keep-comfyui-notebook", action="store_true", help="Не удалять custom node comfyui-notebook")
    parser.add_argument("--keep-comfyui-magicquill", action="store_true", help="Не удалять custom node comfyui_magicquill")
    parser.add_argument("--skip-firewall", action="store_true", help="Не проверять/удалять правила Windows Firewall")
    parser.add_argument("--common-scan-depth", type=int, default=6, help="Глубина поиска Rigel/XMRig артефактов в AppData/ProgramData/Temp")
    parser.add_argument("--deep", action="store_true", help="Глубокий поиск точных Rigel/XMRig артефактов по всем фиксированным дискам")
    parser.add_argument("--delete-outside-comfy", action="store_true", help="В deep-режиме удалять точные Rigel/XMRig артефакты вне ComfyUI, а не только сообщать")
    parser.add_argument("--_elevated", action="store_true", help=argparse.SUPPRESS)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv if argv is not None else sys.argv[1:])
    try_auto_elevate(args)
    cleaner = Cleaner(args)
    return cleaner.run()


if __name__ == "__main__":
    raise SystemExit(main())
