#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Comfy Miner Guard

Portable Windows monitor for ComfyUI miner incidents. It reuses the
one-shot cleanup logic from comfy_miner_cleanup.py, adds a low-noise
monitor loop, JSONL event logging, custom node quarantine, prompt audit,
and Task Scheduler installation helpers.
"""

from __future__ import annotations

import argparse
import ctypes
import dataclasses
import fnmatch
import hashlib
import json
import os
import queue
import re
import shutil
import stat
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Iterable

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from comfy_miner_cleanup import (
    AUTO_SANITIZE_EXTS,
    Cleaner,
    IS_WINDOWS,
    SCRIPT_EXTS,
    TARGET_ARCHIVE_EXTS,
    TARGET_FILE_NAMES,
    TARGET_PREFIXES,
    ps_quote,
)


VERSION = "0.1.0"
TASK_PATH = "\\ComfyMinerGuard\\"
TASK_NAME = "Monitor"
DEFAULT_DATA_DIR = Path(os.environ.get("COMFY_MINER_GUARD_DATA", r"C:\ProgramData\ComfyMinerGuard"))
DEFAULT_CONFIG_PATH = DEFAULT_DATA_DIR / "config.json"
GUARD_NODE_DIR_NAME = "ComfyMinerPromptGuard"


DEFAULT_STRONG_INDICATORS = [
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

DEFAULT_BANNED_CUSTOM_NODE_DIRS = [
    "ComfyUI-RuiquNodes",
    "comfyui-notebook",
    "comfyui_notebook",
    "comfyui-notebook-main",
    "comfyui-notebook-master",
    "install",
    "CVE-2025-67303",
    "comfyui_magicquill_fixed",
    "comfyui-magicquill-fixed",
    "comfyui_magicquill",
    "comfyui-magicquill",
]

DEFAULT_BANNED_NODE_CLASSES_EXACT = [
    "EvaluateMultiple1",
    "EvaluateMultiple3",
    "EvaluateMultiple6",
    "EvaluateMultiple9",
    "EvaluateListMultiple1",
    "EvaluateListMultiple3",
    "EvaluateListMultiple6",
    "EvaluateListMultiple9",
]

DEFAULT_BANNED_NODE_CLASS_REGEX = [
    r"(?i)(python|powershell|shell|terminal|command|exec|eval|notebook)",
]

DEFAULT_PAYLOAD_REGEX = [
    r"(?is)(powershell|cmd\.exe|subprocess|os\.system|popen|start-process).*(invoke-webrequest|curl|wget|expand-archive|zipfile|github\.com|http://|https://)",
    r"(?is)(invoke-webrequest|curl|wget|github\.com|http://|https://).*(powershell|cmd\.exe|subprocess|os\.system|popen|start-process|expand-archive|zipfile)",
]

DEFAULT_CONFIG: dict[str, Any] = {
    "enabled": True,
    "comfyRoots": [r"D:\ComfyUI_windows_portable"],
    "comfyApiUrls": ["http://127.0.0.1:8588"],
    "actionMode": "clean",
    "customNodePolicy": "baseline-plus-denylist",
    "useFileWatchers": True,
    "quickScanIntervalSeconds": 20,
    "promptAuditIntervalSeconds": 60,
    "fullScanIntervalMinutes": 30,
    "deepScanIntervalHours": 168,
    "scanDebounceSeconds": 3,
    "dedupeWindowSeconds": 300,
    "heartbeatIntervalMinutes": 10,
    "logRetentionDays": 30,
    "maxLogFileMb": 5,
    "maxTotalLogMb": 50,
    "deepScanEnabled": True,
    "allowDeleteOutsideComfyExact": True,
    "sanitizeScripts": True,
    "cleanFirewall": True,
    "commonScanDepth": 6,
    "promptGuardEnabled": True,
    "interruptOnSuspiciousPrompt": True,
    "bannedCustomNodeDirs": DEFAULT_BANNED_CUSTOM_NODE_DIRS,
    "bannedNodeClassesExact": DEFAULT_BANNED_NODE_CLASSES_EXACT,
    "bannedNodeClassRegex": DEFAULT_BANNED_NODE_CLASS_REGEX,
    "strongIndicators": DEFAULT_STRONG_INDICATORS,
    "payloadRegex": DEFAULT_PAYLOAD_REGEX,
}

MINIMAL_CONFIG_KEYS = [
    "enabled",
    "comfyRoots",
    "comfyApiUrls",
    "actionMode",
    "customNodePolicy",
    "useFileWatchers",
    "quickScanIntervalSeconds",
    "promptAuditIntervalSeconds",
    "fullScanIntervalMinutes",
    "deepScanIntervalHours",
    "scanDebounceSeconds",
    "logRetentionDays",
    "maxLogFileMb",
    "maxTotalLogMb",
    "deepScanEnabled",
]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def local_stamp() -> str:
    return datetime.now().strftime("%Y%m%d_%H%M%S")


def normalize_path_text(path: str | Path) -> str:
    return str(Path(path).expanduser().resolve(strict=False))


def stable_hash(value: str, length: int = 12) -> str:
    return hashlib.sha256(value.encode("utf-8", errors="replace")).hexdigest()[:length]


def read_json(path: Path, default: Any) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return default
    except Exception:
        return default


def write_json_atomic(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def merge_config(existing: dict[str, Any] | None) -> dict[str, Any]:
    cfg = dict(DEFAULT_CONFIG)
    if existing:
        for key, value in existing.items():
            cfg[key] = value
    return cfg


def config_data_dir(config_path: Path) -> Path:
    return config_path.parent


def is_admin() -> bool:
    if not IS_WINDOWS:
        return os.geteuid() == 0 if hasattr(os, "geteuid") else False
    try:
        return bool(ctypes.windll.shell32.IsUserAnAdmin())
    except Exception:
        return False


def run_powershell(script: str, timeout: int = 120) -> subprocess.CompletedProcess[str]:
    encoded = subprocess.list2cmdline([])
    try:
        import base64

        prelude = """
try {
  $ProgressPreference = 'SilentlyContinue'
  $utf8NoBom = New-Object System.Text.UTF8Encoding -ArgumentList $false
  $OutputEncoding = $utf8NoBom
  [Console]::OutputEncoding = $utf8NoBom
} catch {}
"""
        encoded = base64.b64encode((prelude + script).encode("utf-16le")).decode("ascii")
        return subprocess.run(
            ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-EncodedCommand", encoded],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
    except FileNotFoundError:
        return subprocess.CompletedProcess(["powershell.exe"], 127, "", "powershell.exe not found")


def ps_json(script: str, timeout: int = 120) -> list[dict[str, Any]]:
    cp = run_powershell(script, timeout=timeout)
    if cp.returncode != 0:
        raise RuntimeError((cp.stderr or cp.stdout or f"PowerShell returned {cp.returncode}").strip())
    out = (cp.stdout or "").strip()
    if not out:
        return []
    data = json.loads(out)
    if isinstance(data, dict):
        return [data]
    if isinstance(data, list):
        return [x for x in data if isinstance(x, dict)]
    return []


class JsonlLogger:
    def __init__(self, data_dir: Path, cfg: dict[str, Any]) -> None:
        self.data_dir = data_dir
        self.log_dir = data_dir / "logs"
        self.cfg = cfg
        self._lock = threading.Lock()
        self._dedupe: dict[str, float] = {}
        self.log_dir.mkdir(parents=True, exist_ok=True)

    def _path(self) -> Path:
        return self.log_dir / f"events-{datetime.now().strftime('%Y-%m-%d')}.jsonl"

    def emit(
        self,
        event: str,
        *,
        level: str = "info",
        dedupe_key: str | None = None,
        dedupe_seconds: int | None = None,
        **fields: Any,
    ) -> bool:
        now = time.time()
        if dedupe_key:
            ttl = dedupe_seconds if dedupe_seconds is not None else int(self.cfg.get("dedupeWindowSeconds", 300))
            last = self._dedupe.get(dedupe_key)
            if last is not None and now - last < ttl:
                return False
            self._dedupe[dedupe_key] = now

        row = {
            "ts": utc_now_iso(),
            "level": level,
            "event": event,
        }
        row.update({k: v for k, v in fields.items() if v is not None})

        with self._lock:
            self._rotate_if_needed()
            path = self._path()
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
            self._cleanup()
        return True

    def _rotate_if_needed(self) -> None:
        path = self._path()
        if not path.exists():
            return
        max_bytes = int(self.cfg.get("maxLogFileMb", 5)) * 1024 * 1024
        try:
            if path.stat().st_size < max_bytes:
                return
            for idx in range(4, 0, -1):
                older = path.with_name(path.name + f".{idx}")
                newer = path.with_name(path.name + f".{idx + 1}")
                if older.exists():
                    if idx == 4:
                        older.unlink(missing_ok=True)
                    else:
                        os.replace(older, newer)
            os.replace(path, path.with_name(path.name + ".1"))
        except Exception:
            pass

    def _cleanup(self) -> None:
        try:
            retention_days = int(self.cfg.get("logRetentionDays", 30))
            max_total = int(self.cfg.get("maxTotalLogMb", 50)) * 1024 * 1024
            cutoff = datetime.now() - timedelta(days=retention_days)
            files = [p for p in self.log_dir.glob("*.jsonl*") if p.is_file()]
            for p in files:
                try:
                    if datetime.fromtimestamp(p.stat().st_mtime) < cutoff:
                        p.unlink(missing_ok=True)
                except Exception:
                    pass
            files = sorted(
                [p for p in self.log_dir.glob("*.jsonl*") if p.is_file()],
                key=lambda p: p.stat().st_mtime,
            )
            total = sum(p.stat().st_size for p in files)
            for p in files:
                if total <= max_total:
                    break
                try:
                    size = p.stat().st_size
                    p.unlink(missing_ok=True)
                    total -= size
                except Exception:
                    pass
        except Exception:
            pass


class StateStore:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.data: dict[str, Any] = read_json(path, {})

    def save(self) -> None:
        write_json_atomic(self.path, self.data)

    def get_baseline(self, custom_nodes_root: Path) -> set[str]:
        baselines = self.data.setdefault("customNodeBaseline", {})
        key = normalize_path_text(custom_nodes_root)
        return set(str(x) for x in baselines.get(key, []))

    def set_baseline(self, custom_nodes_root: Path, names: Iterable[str]) -> None:
        baselines = self.data.setdefault("customNodeBaseline", {})
        key = normalize_path_text(custom_nodes_root)
        baselines[key] = sorted(set(names), key=str.lower)

    def add_allowed_node(self, custom_nodes_root: Path, name: str) -> None:
        current = self.get_baseline(custom_nodes_root)
        current.add(name)
        self.set_baseline(custom_nodes_root, current)


class GuardCleaner(Cleaner):
    def __init__(self, comfy_root: Path, cfg: dict[str, Any], logger: JsonlLogger, *, dry_run: bool = False, deep: bool = False) -> None:
        args = SimpleNamespace(
            comfy_path=str(comfy_root),
            dry_run=dry_run or str(cfg.get("actionMode", "clean")).lower() == "dry-run",
            no_elevate=True,
            no_sanitize_scripts=not bool(cfg.get("sanitizeScripts", True)),
            keep_comfyui_notebook=True,
            keep_comfyui_magicquill=True,
            skip_firewall=not bool(cfg.get("cleanFirewall", True)),
            common_scan_depth=int(cfg.get("commonScanDepth", 6)),
            deep=deep,
            delete_outside_comfy=bool(cfg.get("allowDeleteOutsideComfyExact", True)),
            _elevated=True,
        )
        super().__init__(args)
        self.logger = logger

    def log(self, message: str, level: str = "INFO") -> None:
        if level.upper() in {"WARN", "ERROR"}:
            self.logger.emit(
                "cleaner_message",
                level=level.lower(),
                message=message,
                comfyRoot=str(self.comfy_root),
                dedupe_key=f"cleaner:{level}:{stable_hash(message)}",
                dedupe_seconds=300,
            )

    def is_own_cleanup_script(self, path: Path) -> bool:
        name = path.name.lower()
        if name in {"comfy_miner_cleanup.py", "comfy_miner_guard.py"}:
            return True
        parts = {part.lower() for part in path.parts}
        if GUARD_NODE_DIR_NAME.lower() in parts:
            return True
        return super().is_own_cleanup_script(path)

    def record(self, category: str, target: str, action: str, status: str, detail: str = "") -> None:
        super().record(category, target, action, status, detail)
        if status.lower() in {"ok", "error", "failed", "warning", "dry-run"}:
            self.logger.emit(
                "action_taken",
                level="error" if status.lower() in {"error", "failed"} else "info",
                category=category,
                target=target,
                action=action,
                status=status,
                detail=detail[:600] if detail else "",
                comfyRoot=str(self.comfy_root),
                dedupe_key=f"action:{category}:{target}:{action}:{status}:{stable_hash(detail)}",
                dedupe_seconds=60,
            )


class PromptDetector:
    def __init__(self, cfg: dict[str, Any]) -> None:
        self.cfg = cfg
        self.token_indicators = {"rigel", "xmrig", "kryptex", "fishhash", "randomx", "monero"}
        self.strong_indicators = [str(x).lower() for x in cfg.get("strongIndicators", DEFAULT_STRONG_INDICATORS)]
        self.exact_classes = {str(x) for x in cfg.get("bannedNodeClassesExact", DEFAULT_BANNED_NODE_CLASSES_EXACT)}
        self.class_regex = [re.compile(str(x)) for x in cfg.get("bannedNodeClassRegex", DEFAULT_BANNED_NODE_CLASS_REGEX)]
        self.payload_regex = [re.compile(str(x)) for x in cfg.get("payloadRegex", DEFAULT_PAYLOAD_REGEX)]

    def text_has_indicator(self, text: str | None) -> bool:
        if not text:
            return False
        lower = text.lower()
        for ind in self.strong_indicators:
            if ind in self.token_indicators:
                if re.search(rf"(?<![a-z0-9_]){re.escape(ind)}(?![a-z0-9_])", lower):
                    return True
            elif ind in lower:
                return True
        return False

    def text_has_payload_shape(self, text: str | None) -> bool:
        if not text:
            return False
        return any(rx.search(text) for rx in self.payload_regex)

    def class_is_banned(self, class_type: str | None) -> bool:
        if not class_type:
            return False
        if class_type in self.exact_classes:
            return True
        return any(rx.search(class_type) for rx in self.class_regex)

    def inspect_prompt_json(self, payload: Any) -> list[dict[str, str]]:
        findings: list[dict[str, str]] = []
        prompt = payload.get("prompt") if isinstance(payload, dict) else payload
        if isinstance(prompt, dict):
            for node_id, node in prompt.items():
                if not isinstance(node, dict):
                    continue
                class_type = str(node.get("class_type") or "")
                if self.class_is_banned(class_type):
                    findings.append({"type": "banned_node_class", "node": str(node_id), "value": class_type})
                node_text = json.dumps(node, ensure_ascii=False, default=str)
                if self.text_has_indicator(node_text):
                    findings.append({"type": "miner_indicator", "node": str(node_id), "value": class_type})
                elif self.text_has_payload_shape(node_text):
                    findings.append({"type": "payload_shape", "node": str(node_id), "value": class_type})
        else:
            text = json.dumps(payload, ensure_ascii=False, default=str)
            if self.text_has_indicator(text):
                findings.append({"type": "miner_indicator", "node": "", "value": ""})
            elif self.text_has_payload_shape(text):
                findings.append({"type": "payload_shape", "node": "", "value": ""})
        return findings


class WindowsDirectoryWatcher:
    def __init__(self, paths: Iterable[Path], event_queue: "queue.Queue[Path]", logger: JsonlLogger) -> None:
        self.paths = [Path(p) for p in paths if Path(p).exists()]
        self.event_queue = event_queue
        self.logger = logger
        self._threads: list[threading.Thread] = []
        self._stop = threading.Event()

    def start(self) -> None:
        if not IS_WINDOWS:
            return
        for path in self.paths:
            t = threading.Thread(target=self._watch_path, args=(path,), daemon=True)
            t.start()
            self._threads.append(t)

    def stop(self) -> None:
        self._stop.set()

    def _watch_path(self, path: Path) -> None:
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CreateFileW.restype = ctypes.c_void_p
        kernel32.ReadDirectoryChangesW.restype = ctypes.c_bool
        kernel32.CloseHandle.restype = ctypes.c_bool
        FILE_LIST_DIRECTORY = 0x0001
        FILE_SHARE_READ = 0x00000001
        FILE_SHARE_WRITE = 0x00000002
        FILE_SHARE_DELETE = 0x00000004
        OPEN_EXISTING = 3
        FILE_FLAG_BACKUP_SEMANTICS = 0x02000000
        FILE_NOTIFY_CHANGE_FILE_NAME = 0x00000001
        FILE_NOTIFY_CHANGE_DIR_NAME = 0x00000002
        FILE_NOTIFY_CHANGE_ATTRIBUTES = 0x00000004
        FILE_NOTIFY_CHANGE_SIZE = 0x00000008
        FILE_NOTIFY_CHANGE_LAST_WRITE = 0x00000010
        FILE_NOTIFY_CHANGE_CREATION = 0x00000040
        INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value

        handle = kernel32.CreateFileW(
            str(path),
            FILE_LIST_DIRECTORY,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            None,
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS,
            None,
        )
        if handle == INVALID_HANDLE_VALUE:
            self.logger.emit("watcher_error", level="warning", path=str(path), detail="CreateFileW failed")
            return

        filters = (
            FILE_NOTIFY_CHANGE_FILE_NAME
            | FILE_NOTIFY_CHANGE_DIR_NAME
            | FILE_NOTIFY_CHANGE_ATTRIBUTES
            | FILE_NOTIFY_CHANGE_SIZE
            | FILE_NOTIFY_CHANGE_LAST_WRITE
            | FILE_NOTIFY_CHANGE_CREATION
        )
        try:
            while not self._stop.is_set():
                buf = ctypes.create_string_buffer(65536)
                bytes_returned = ctypes.c_ulong(0)
                ok = kernel32.ReadDirectoryChangesW(
                    handle,
                    buf,
                    ctypes.sizeof(buf),
                    True,
                    filters,
                    ctypes.byref(bytes_returned),
                    None,
                    None,
                )
                if not ok or bytes_returned.value == 0:
                    time.sleep(1)
                    continue
                base = ctypes.addressof(buf)
                offset = 0
                while True:
                    next_offset = ctypes.c_ulong.from_address(base + offset).value
                    name_len = ctypes.c_ulong.from_address(base + offset + 8).value
                    name = ctypes.wstring_at(base + offset + 12, name_len // 2)
                    if name:
                        self.event_queue.put(path / name)
                    if next_offset == 0:
                        break
                    offset += next_offset
        except Exception as e:
            self.logger.emit("watcher_error", level="warning", path=str(path), detail=str(e))
        finally:
            try:
                kernel32.CloseHandle(handle)
            except Exception:
                pass


@dataclasses.dataclass
class ScanCounters:
    quick: int = 0
    full: int = 0
    deep: int = 0
    prompt: int = 0
    path_events: int = 0


class ComfyMinerGuard:
    def __init__(self, config_path: Path = DEFAULT_CONFIG_PATH) -> None:
        self.config_path = Path(config_path)
        self.data_dir = config_data_dir(self.config_path)
        raw = read_json(self.config_path, {})
        self.raw_cfg = raw if isinstance(raw, dict) else {}
        self.cfg = merge_config(self.raw_cfg)
        self.logger = JsonlLogger(self.data_dir, self.cfg)
        self.state = StateStore(self.data_dir / "state.json")
        self.detector = PromptDetector(self.cfg)
        self.event_queue: "queue.Queue[Path]" = queue.Queue()
        self.counters = ScanCounters()

    @property
    def comfy_roots(self) -> list[Path]:
        return [Path(str(p)).expanduser().resolve(strict=False) for p in self.cfg.get("comfyRoots", [])]

    @property
    def comfy_api_urls(self) -> list[str]:
        return [str(x).rstrip("/") for x in self.cfg.get("comfyApiUrls", []) if str(x).strip()]

    def reload_config_if_changed(self) -> None:
        try:
            mtime = self.config_path.stat().st_mtime
        except Exception:
            return
        if self.state.data.get("_configMtime") == mtime:
            return
        raw = read_json(self.config_path, {})
        self.raw_cfg = raw if isinstance(raw, dict) else {}
        self.cfg = merge_config(self.raw_cfg)
        self.logger.cfg = self.cfg
        self.detector = PromptDetector(self.cfg)
        self.state.data["_configMtime"] = mtime

    def save_config(self) -> None:
        out = dict(self.raw_cfg)
        for key in MINIMAL_CONFIG_KEYS:
            if key in self.cfg:
                out[key] = self.cfg[key]
        write_json_atomic(self.config_path, out)
        self.raw_cfg = dict(out)
        try:
            self.state.data["_configMtime"] = self.config_path.stat().st_mtime
        except Exception:
            pass
        self.state.save()

    def validate_comfy_root(self, root: Path) -> bool:
        return (root / "ComfyUI" / "main.py").exists() or (root / "main.py").exists()

    def custom_nodes_roots(self, comfy_root: Path) -> list[Path]:
        candidates = [
            comfy_root / "ComfyUI" / "custom_nodes",
            comfy_root / "custom_nodes",
        ]
        out: list[Path] = []
        seen: set[str] = set()
        for p in candidates:
            key = normalize_path_text(p).lower()
            if key not in seen:
                seen.add(key)
                out.append(p)
        return out

    def create_baseline(self, *, force: bool = False) -> None:
        for root in self.comfy_roots:
            for cn_root in self.custom_nodes_roots(root):
                if not cn_root.exists():
                    continue
                if self.state.get_baseline(cn_root) and not force:
                    continue
                names = []
                for child in safe_iterdir(cn_root):
                    if not child.is_dir():
                        continue
                    if child.name == GUARD_NODE_DIR_NAME:
                        continue
                    if self.is_banned_custom_node_name(child.name):
                        continue
                    names.append(child.name)
                self.state.set_baseline(cn_root, names)
                self.logger.emit("baseline_created", root=str(cn_root), count=len(names))
        self.state.save()

    def is_banned_custom_node_name(self, name: str) -> bool:
        patterns = [str(x).lower() for x in self.cfg.get("bannedCustomNodeDirs", DEFAULT_BANNED_CUSTOM_NODE_DIRS)]
        lower = name.lower()
        return any(fnmatch.fnmatch(lower, pat.lower()) for pat in patterns)

    def scan_custom_nodes(self, comfy_root: Path, *, dry_run: bool = False) -> int:
        quarantined = 0
        policy = str(self.cfg.get("customNodePolicy", "baseline-plus-denylist")).lower()
        for cn_root in self.custom_nodes_roots(comfy_root):
            if not cn_root.exists():
                continue
            baseline_key = normalize_path_text(cn_root)
            baseline_known = baseline_key in self.state.data.get("customNodeBaseline", {})
            baseline = self.state.get_baseline(cn_root)
            for child in safe_iterdir(cn_root):
                if not child.is_dir():
                    continue
                if child.name == GUARD_NODE_DIR_NAME:
                    continue
                lower = child.name.lower()
                if lower == "__pycache__" or lower.endswith(".disabled"):
                    continue
                reason = None
                if self.is_banned_custom_node_name(child.name):
                    reason = "banned_custom_node_dir"
                elif policy == "baseline-plus-denylist" and baseline_known and child.name not in baseline:
                    reason = "custom_node_not_in_baseline"
                elif policy == "baseline-plus-denylist" and not baseline_known:
                    self.logger.emit(
                        "baseline_missing",
                        level="warning",
                        root=str(cn_root),
                        detail="Custom node baseline is missing; only denylist is enforced until install creates a baseline.",
                        dedupe_key=f"baseline_missing:{baseline_key}",
                        dedupe_seconds=3600,
                    )
                if reason:
                    quarantined += 1
                    self.quarantine_path(child, reason=reason, comfy_root=comfy_root, dry_run=dry_run)
        return quarantined

    def quarantine_path(self, path: Path, *, reason: str, comfy_root: Path, dry_run: bool = False) -> None:
        target = Path(path).resolve(strict=False)
        self.logger.emit(
            "finding_detected",
            level="warning",
            category="custom_node",
            target=str(target),
            reason=reason,
            comfyRoot=str(comfy_root),
            dedupe_key=f"finding:custom_node:{str(target).lower()}:{reason}",
            dedupe_seconds=60,
        )
        if dry_run or str(self.cfg.get("actionMode", "clean")).lower() == "dry-run":
            self.logger.emit("action_taken", category="custom_node", action="quarantine", status="dry-run", target=str(target), reason=reason)
            return
        try:
            self.prepare_tree_for_move(target)
            disabled = self.disabled_path_for(target)
            try:
                target.rename(disabled)
                self.logger.emit(
                    "node_quarantined",
                    category="custom_node",
                    target=str(target),
                    quarantinePath=str(disabled),
                    reason=reason,
                    method="rename_disabled",
                    restartRequired=True,
                    comfyRoot=str(comfy_root),
                )
                return
            except Exception as rename_error:
                self.logger.emit(
                    "action_taken",
                    level="warning",
                    category="custom_node",
                    action="disable_by_rename",
                    status="error",
                    target=str(target),
                    reason=reason,
                    detail=str(rename_error),
                    dedupe_key=f"rename_error:{str(target).lower()}:{type(rename_error).__name__}",
                    dedupe_seconds=300,
                )

            qdir = self.data_dir / "quarantine" / local_stamp()
            qdir.mkdir(parents=True, exist_ok=True)
            dest = qdir / f"{stable_hash(str(target.parent))}_{target.name}"
            idx = 1
            while dest.exists():
                dest = qdir / f"{stable_hash(str(target.parent))}_{target.name}.{idx}"
                idx += 1
            shutil.move(str(target), str(dest))
            self.logger.emit(
                "node_quarantined",
                category="custom_node",
                target=str(target),
                quarantinePath=str(dest),
                reason=reason,
                method="move_to_programdata",
                restartRequired=True,
                comfyRoot=str(comfy_root),
            )
        except Exception as e:
            self.logger.emit(
                "action_taken",
                level="error",
                category="custom_node",
                action="quarantine",
                status="error",
                target=str(target),
                reason=reason,
                detail=str(e),
            )

    def disabled_path_for(self, path: Path) -> Path:
        base = path.with_name(path.name + ".disabled")
        if not base.exists():
            return base
        return path.with_name(f"{path.name}_{local_stamp()}.disabled")

    def prepare_tree_for_move(self, path: Path) -> None:
        if IS_WINDOWS:
            try:
                subprocess.run(["attrib.exe", "-R", "-S", "-H", str(path), "/S", "/D"], capture_output=True, timeout=60)
            except Exception:
                pass
        try:
            if path.is_dir():
                for dirpath, dirnames, filenames in os.walk(path):
                    for name in dirnames + filenames:
                        p = Path(dirpath) / name
                        try:
                            os.chmod(p, stat.S_IWRITE | stat.S_IREAD)
                        except Exception:
                            pass
            os.chmod(path, stat.S_IWRITE | stat.S_IREAD)
        except Exception:
            pass

    def make_cleaner(self, comfy_root: Path, *, dry_run: bool = False, deep: bool = False) -> GuardCleaner:
        return GuardCleaner(comfy_root, self.cfg, self.logger, dry_run=dry_run, deep=deep)

    def scan_top_artifacts(self, comfy_root: Path, *, dry_run: bool = False) -> int:
        cleaner = self.make_cleaner(comfy_root, dry_run=dry_run)
        removed = 0
        for child in safe_iterdir(comfy_root):
            if cleaner.path_is_target_artifact(child):
                removed += 1
                cleaner.remove_path(child, "target miner artifact in ComfyUI root", allow_outside_comfy=False)
        return removed

    def scan_path_event(self, path: Path, *, dry_run: bool = False) -> None:
        path = Path(path)
        root = self.find_comfy_root_for_path(path)
        if not root:
            return
        cleaner = self.make_cleaner(root, dry_run=dry_run)
        target = path
        if target.exists() and cleaner.path_is_target_artifact(target):
            cleaner.remove_path(target, "target miner artifact from filesystem event", allow_outside_comfy=False)
            self.counters.path_events += 1
            return
        for parent in [path, *path.parents]:
            if parent.name == "custom_nodes":
                self.scan_custom_nodes(root, dry_run=dry_run)
                self.counters.path_events += 1
                return
        if target.exists() and target.is_file() and target.suffix.lower() in SCRIPT_EXTS:
            self.scan_single_script(root, target, dry_run=dry_run)
            self.counters.path_events += 1

    def scan_single_script(self, comfy_root: Path, path: Path, *, dry_run: bool = False) -> None:
        if not path.exists() or path.suffix.lower() not in SCRIPT_EXTS:
            return
        cleaner = self.make_cleaner(comfy_root, dry_run=dry_run)
        try:
            text, enc = cleaner.read_text_best_effort(path)
            hits = cleaner.suspicious_script_lines(text)
            if hits:
                cleaner.sanitize_script_file(path, hits, enc)
        except Exception as e:
            self.logger.emit("scan_error", level="warning", category="script", target=str(path), detail=str(e))

    def find_comfy_root_for_path(self, path: Path) -> Path | None:
        try:
            p = path.resolve(strict=False)
        except Exception:
            p = path
        for root in self.comfy_roots:
            try:
                r = root.resolve(strict=False)
                if p == r or r in p.parents:
                    return root
            except Exception:
                p_txt = str(p).lower().replace("/", "\\")
                r_txt = str(root).lower().replace("/", "\\").rstrip("\\")
                if p_txt == r_txt or p_txt.startswith(r_txt + "\\"):
                    return root
        return None

    def quick_scan(self, *, dry_run: bool = False) -> None:
        self.reload_config_if_changed()
        if not self.cfg.get("enabled", True):
            return
        total_records = 0
        for root in self.comfy_roots:
            cleaner = self.make_cleaner(root, dry_run=dry_run)
            before = len(cleaner.records)
            cleaner.terminate_miner_processes()
            self.scan_top_artifacts(root, dry_run=dry_run)
            self.scan_custom_nodes(root, dry_run=dry_run)
            total_records += len(cleaner.records) - before
        self.counters.quick += 1
        if total_records:
            self.logger.emit("scan_summary", scan="quick", records=total_records, dryRun=dry_run)

    def full_scan(self, *, dry_run: bool = False) -> None:
        self.reload_config_if_changed()
        if not self.cfg.get("enabled", True):
            return
        total_records = 0
        for root in self.comfy_roots:
            cleaner = self.make_cleaner(root, dry_run=dry_run)
            before = len(cleaner.records)
            cleaner.terminate_miner_processes()
            cleaner.remove_comfy_artifacts()
            self.scan_custom_nodes(root, dry_run=dry_run)
            cleaner.scan_comfy_scripts()
            cleaner.clean_registry_startup()
            cleaner.clean_scheduled_tasks()
            cleaner.clean_services()
            cleaner.clean_startup_folders()
            cleaner.clean_wmi_persistence()
            cleaner.clean_defender_exclusions()
            if bool(self.cfg.get("cleanFirewall", True)):
                cleaner.clean_firewall_rules()
            cleaner.clean_common_artifacts()
            total_records += len(cleaner.records) - before
        self.counters.full += 1
        self.state.data["lastFullScanUtc"] = utc_now_iso()
        self.state.save()
        self.logger.emit("scan_summary", scan="full", records=total_records, dryRun=dry_run)

    def deep_scan(self, *, dry_run: bool = False) -> None:
        if not self.cfg.get("deepScanEnabled", True):
            return
        total_records = 0
        for root in self.comfy_roots:
            cleaner = self.make_cleaner(root, dry_run=dry_run, deep=True)
            before = len(cleaner.records)
            cleaner.deep_scan()
            total_records += len(cleaner.records) - before
        self.counters.deep += 1
        self.state.data["lastDeepScanUtc"] = utc_now_iso()
        self.state.save()
        self.logger.emit("scan_summary", scan="deep", records=total_records, dryRun=dry_run)

    def prompt_audit(self) -> None:
        self.reload_config_if_changed()
        if not self.cfg.get("enabled", True):
            return
        seen = set(self.state.data.setdefault("seenPromptIds", []))
        new_seen = set(seen)
        findings_count = 0
        for base_url in self.comfy_api_urls:
            for endpoint in ("history?max_items=30", "queue"):
                url = f"{base_url}/{endpoint}"
                try:
                    data = self.fetch_json(url, timeout=5)
                except Exception as e:
                    self.logger.emit(
                        "comfy_api_error",
                        level="warning",
                        url=url,
                        detail=str(e),
                        dedupe_key=f"api_error:{url}:{type(e).__name__}",
                        dedupe_seconds=1800,
                    )
                    continue
                items = self.extract_prompt_items(data)
                for item_id, payload in items:
                    if item_id and item_id in seen:
                        continue
                    findings = self.detector.inspect_prompt_json(payload)
                    if findings:
                        findings_count += len(findings)
                        self.logger.emit(
                            "prompt_suspicious",
                            level="warning",
                            url=base_url,
                            itemId=item_id,
                            findings=findings[:8],
                            dedupe_key=f"prompt:{base_url}:{item_id or stable_hash(json.dumps(payload, default=str)[:2000])}",
                            dedupe_seconds=3600,
                        )
                        if endpoint == "queue" and bool(self.cfg.get("interruptOnSuspiciousPrompt", True)):
                            self.interrupt_comfy(base_url)
                    if item_id:
                        new_seen.add(item_id)
        if len(new_seen) > 500:
            new_seen = set(sorted(new_seen)[-500:])
        self.state.data["seenPromptIds"] = sorted(new_seen)
        self.state.save()
        self.counters.prompt += 1
        if findings_count:
            self.logger.emit("scan_summary", scan="prompt_audit", findings=findings_count)

    def fetch_json(self, url: str, timeout: int = 5) -> Any:
        req = urllib.request.Request(url, headers={"User-Agent": f"ComfyMinerGuard/{VERSION}"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8", errors="replace"))

    def post_json(self, url: str, payload: dict[str, Any], timeout: int = 5) -> int:
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=data,
            headers={"User-Agent": f"ComfyMinerGuard/{VERSION}", "Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return int(resp.status)

    def interrupt_comfy(self, base_url: str) -> None:
        try:
            status = self.post_json(f"{base_url}/interrupt", {})
            self.logger.emit("comfy_interrupted", url=base_url, status=status)
        except Exception as e:
            self.logger.emit(
                "comfy_interrupt_error",
                level="warning",
                url=base_url,
                detail=str(e),
                dedupe_key=f"interrupt_error:{base_url}:{type(e).__name__}",
                dedupe_seconds=300,
            )

    def extract_prompt_items(self, data: Any) -> list[tuple[str, Any]]:
        items: list[tuple[str, Any]] = []
        if isinstance(data, dict) and "queue_running" in data:
            for key in ("queue_running", "queue_pending"):
                for row in data.get(key) or []:
                    if isinstance(row, list) and len(row) >= 3:
                        items.append((str(row[1]), {"prompt": row[2]}))
                    elif isinstance(row, dict):
                        item_id = str(row.get("prompt_id") or row.get("id") or "")
                        items.append((item_id, row))
            return items
        if isinstance(data, dict):
            for prompt_id, row in data.items():
                if isinstance(row, dict) and "prompt" in row:
                    items.append((str(prompt_id), row))
                elif isinstance(row, dict):
                    items.append((str(prompt_id), {"prompt": row}))
        return items

    def watcher_paths(self) -> list[Path]:
        paths: list[Path] = []
        for root in self.comfy_roots:
            paths.append(root)
            for rel in ("ComfyUI/custom_nodes", "custom_nodes", "ComfyUI/user"):
                p = root / rel
                if p.exists():
                    paths.append(p)
        seen: set[str] = set()
        out: list[Path] = []
        for p in paths:
            key = normalize_path_text(p).lower()
            if key not in seen and p.exists():
                seen.add(key)
                out.append(p)
        return out

    def monitor(self) -> int:
        if not is_admin():
            self.logger.emit("monitor_started_without_admin", level="warning")
        self.create_baseline(force=False)
        self.ensure_prompt_guard()
        self.logger.emit(
            "monitor_started",
            version=VERSION,
            comfyRoots=[str(x) for x in self.comfy_roots],
            configPath=str(self.config_path),
        )
        watcher = None
        if bool(self.cfg.get("useFileWatchers", True)):
            watcher = WindowsDirectoryWatcher(self.watcher_paths(), self.event_queue, self.logger)
            watcher.start()
            self.logger.emit("watchers_started", count=len(watcher.paths), paths=[str(p) for p in watcher.paths])

        now = time.monotonic()
        next_quick = now
        next_prompt = now + 10
        next_full = now + 30
        next_deep = now + max(3600, int(self.cfg.get("deepScanIntervalHours", 168)) * 3600)
        next_heartbeat = now + int(self.cfg.get("heartbeatIntervalMinutes", 10)) * 60
        pending_paths: dict[str, tuple[Path, float]] = {}

        try:
            while True:
                self.reload_config_if_changed()
                if not self.cfg.get("enabled", True):
                    time.sleep(5)
                    continue

                while True:
                    try:
                        p = self.event_queue.get_nowait()
                        pending_paths[normalize_path_text(p).lower()] = (p, time.monotonic())
                    except queue.Empty:
                        break

                now = time.monotonic()
                debounce = int(self.cfg.get("scanDebounceSeconds", 3))
                due = [key for key, (_, ts) in pending_paths.items() if now - ts >= debounce]
                for key in due[:100]:
                    p, _ = pending_paths.pop(key)
                    self.scan_path_event(p)

                if now >= next_quick:
                    self.quick_scan()
                    next_quick = now + max(5, int(self.cfg.get("quickScanIntervalSeconds", 20)))

                if now >= next_prompt:
                    self.prompt_audit()
                    next_prompt = now + max(15, int(self.cfg.get("promptAuditIntervalSeconds", 60)))

                if now >= next_full:
                    self.full_scan()
                    next_full = now + max(60, int(self.cfg.get("fullScanIntervalMinutes", 30)) * 60)

                if now >= next_deep:
                    self.deep_scan()
                    next_deep = now + max(3600, int(self.cfg.get("deepScanIntervalHours", 168)) * 3600)

                if now >= next_heartbeat:
                    self.logger.emit(
                        "monitor_heartbeat",
                        counters=dataclasses.asdict(self.counters),
                        dedupe_key="monitor_heartbeat",
                        dedupe_seconds=int(self.cfg.get("heartbeatIntervalMinutes", 10)) * 60,
                    )
                    next_heartbeat = now + int(self.cfg.get("heartbeatIntervalMinutes", 10)) * 60

                time.sleep(1)
        except KeyboardInterrupt:
            self.logger.emit("monitor_stopped", reason="KeyboardInterrupt")
            return 130
        except Exception as e:
            self.logger.emit("monitor_crashed", level="error", detail=str(e), traceback=traceback.format_exc())
            return 1
        finally:
            if watcher:
                watcher.stop()

    def install(self, comfy_root: Path, *, start: bool = False, force_baseline: bool = False) -> None:
        comfy_root = Path(comfy_root).expanduser().resolve(strict=False)
        if not self.validate_comfy_root(comfy_root):
            raise SystemExit(f"ComfyUI root does not look valid: {comfy_root}")

        roots = [normalize_path_text(x) for x in self.cfg.get("comfyRoots", [])]
        root_text = normalize_path_text(comfy_root)
        if root_text not in roots:
            roots.append(root_text)
        self.cfg["comfyRoots"] = roots
        self.cfg.setdefault("comfyApiUrls", DEFAULT_CONFIG["comfyApiUrls"])
        self.save_config()
        self.create_baseline(force=force_baseline)
        self.ensure_prompt_guard()
        self.register_task(start=start)
        self.logger.emit("installed", comfyRoot=root_text, start=start, version=VERSION)

    def ensure_prompt_guard(self) -> None:
        if not bool(self.cfg.get("promptGuardEnabled", True)):
            return
        for root in self.comfy_roots:
            cn_root = root / "ComfyUI" / "custom_nodes"
            if not cn_root.exists():
                cn_root = root / "custom_nodes"
            if not cn_root.exists():
                continue
            guard_dir = cn_root / GUARD_NODE_DIR_NAME
            guard_dir.mkdir(parents=True, exist_ok=True)
            init_path = guard_dir / "__init__.py"
            init_path.write_text(PROMPT_GUARD_INIT.format(config_path=str(self.config_path).replace("\\", "\\\\")), encoding="utf-8")
            self.logger.emit("prompt_guard_installed", path=str(init_path), comfyRoot=str(root))

    def register_task(self, *, start: bool = False) -> None:
        if not IS_WINDOWS:
            return
        if not is_admin():
            raise SystemExit("Task Scheduler install requires an elevated PowerShell session.")
        python_exe = find_python_for_task(self.comfy_roots, fallback=sys.executable)
        script_path = Path(__file__).resolve()
        action_args = f'"{script_path}" monitor --config "{self.config_path}"'
        ps = f"""
$taskPath = {ps_quote(TASK_PATH)}
$taskName = {ps_quote(TASK_NAME)}
$python = {ps_quote(str(python_exe))}
$arguments = {ps_quote(action_args)}
try {{
  $action = New-ScheduledTaskAction -Execute $python -Argument $arguments
  $trigger = New-ScheduledTaskTrigger -AtStartup
  try {{ $trigger.Delay = 'PT30S' }} catch {{}}
  $principal = New-ScheduledTaskPrincipal -UserId 'SYSTEM' -LogonType ServiceAccount -RunLevel Highest

  $settingsCommand = Get-Command New-ScheduledTaskSettingsSet -ErrorAction Stop
  $settingsParams = @{{}}
  if ($settingsCommand.Parameters.ContainsKey('MultipleInstances')) {{ $settingsParams['MultipleInstances'] = 'IgnoreNew' }}
  if ($settingsCommand.Parameters.ContainsKey('AllowStartIfOnBatteries')) {{ $settingsParams['AllowStartIfOnBatteries'] = $true }}
  if ($settingsCommand.Parameters.ContainsKey('StartWhenAvailable')) {{ $settingsParams['StartWhenAvailable'] = $true }}
  if ($settingsCommand.Parameters.ContainsKey('RestartCount')) {{ $settingsParams['RestartCount'] = 3 }}
  if ($settingsCommand.Parameters.ContainsKey('RestartInterval')) {{ $settingsParams['RestartInterval'] = New-TimeSpan -Minutes 1 }}
  if ($settingsCommand.Parameters.ContainsKey('ExecutionTimeLimit')) {{ $settingsParams['ExecutionTimeLimit'] = New-TimeSpan -Seconds 0 }}
  $settings = New-ScheduledTaskSettingsSet @settingsParams
  try {{ $settings.DisallowStartIfOnBatteries = $false }} catch {{}}
  try {{ $settings.StopIfGoingOnBatteries = $false }} catch {{}}
  try {{ $settings.ExecutionTimeLimit = 'PT0S' }} catch {{}}

  Register-ScheduledTask -TaskPath $taskPath -TaskName $taskName -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Description 'Comfy Miner Guard monitor' -Force | Out-Null
  if ({'$true' if start else '$false'}) {{
    Start-ScheduledTask -TaskPath $taskPath -TaskName $taskName
  }}
}} catch {{
  Write-Error $_
  exit 1
}}
"""
        cp = run_powershell(ps, timeout=120)
        if cp.returncode != 0:
            raise SystemExit((cp.stderr or cp.stdout or "Failed to register scheduled task").strip())
        self.logger.emit("task_registered", taskPath=TASK_PATH, taskName=TASK_NAME, python=str(python_exe), start=start)

    def unregister_task(self) -> None:
        if not IS_WINDOWS:
            return
        ps = f"""
Unregister-ScheduledTask -TaskPath {ps_quote(TASK_PATH)} -TaskName {ps_quote(TASK_NAME)} -Confirm:$false -ErrorAction SilentlyContinue
"""
        cp = run_powershell(ps, timeout=60)
        if cp.returncode != 0:
            raise SystemExit((cp.stderr or cp.stdout or "Failed to unregister scheduled task").strip())
        self.logger.emit("task_unregistered", taskPath=TASK_PATH, taskName=TASK_NAME)

    def status(self) -> dict[str, Any]:
        task: dict[str, Any] | None = None
        if IS_WINDOWS:
            try:
                rows = ps_json(
                    f"""
try {{
  $t = Get-ScheduledTask -TaskPath {ps_quote(TASK_PATH)} -TaskName {ps_quote(TASK_NAME)} -ErrorAction SilentlyContinue
}} catch {{
  $t = $null
}}
if ($t) {{
  $info = Get-ScheduledTaskInfo -TaskPath {ps_quote(TASK_PATH)} -TaskName {ps_quote(TASK_NAME)} -ErrorAction SilentlyContinue
  [PSCustomObject]@{{
    State = [string]$t.State
    LastRunTime = [string]$info.LastRunTime
    LastTaskResult = [string]$info.LastTaskResult
    NextRunTime = [string]$info.NextRunTime
  }} | ConvertTo-Json -Compress
}}
exit 0
""",
                    timeout=60,
                )
                task = rows[0] if rows else None
            except Exception as e:
                task = {"error": str(e)}
        return {
            "version": VERSION,
            "configPath": str(self.config_path),
            "dataDir": str(self.data_dir),
            "enabled": bool(self.cfg.get("enabled", True)),
            "comfyRoots": [str(x) for x in self.comfy_roots],
            "comfyApiUrls": self.comfy_api_urls,
            "task": task,
            "lastFullScanUtc": self.state.data.get("lastFullScanUtc"),
            "lastDeepScanUtc": self.state.data.get("lastDeepScanUtc"),
        }


def safe_iterdir(path: Path) -> list[Path]:
    try:
        return list(path.iterdir())
    except Exception:
        return []


def find_python_for_task(comfy_roots: Iterable[Path], fallback: str) -> Path:
    for root in comfy_roots:
        for rel in (r"python_embeded\python.exe", r"python_embedded\python.exe"):
            candidate = root / rel
            if candidate.exists():
                return candidate
    return Path(fallback)


def install_default_config(config_path: Path, comfy_root: Path | None = None) -> dict[str, Any]:
    existing = read_json(config_path, {}) if config_path.exists() else {}
    cfg = existing if isinstance(existing, dict) else {}
    if not cfg:
        cfg = {key: DEFAULT_CONFIG[key] for key in MINIMAL_CONFIG_KEYS}
    if comfy_root:
        roots = [normalize_path_text(x) for x in cfg.get("comfyRoots", [])]
        root_text = normalize_path_text(comfy_root)
        if not config_path.exists() or roots == [normalize_path_text(DEFAULT_CONFIG["comfyRoots"][0])]:
            roots = [root_text]
        elif root_text not in roots:
            roots = [root_text] + [x for x in roots if x.lower() != root_text.lower()]
        cfg["comfyRoots"] = roots
    write_json_atomic(config_path, cfg)
    return cfg


PROMPT_GUARD_INIT = r'''
import datetime
import hashlib
import json
import os
import re
from pathlib import Path

NODE_CLASS_MAPPINGS = {{}}
NODE_DISPLAY_NAME_MAPPINGS = {{}}

CONFIG_PATH = Path(os.environ.get("COMFY_MINER_GUARD_CONFIG", r"{config_path}"))
DEFAULT_DATA_DIR = Path(os.environ.get("COMFY_MINER_GUARD_DATA", r"C:\ProgramData\ComfyMinerGuard"))
DEFAULT_STRONG = ["rigel", "xmrig", "stratum+", "stratum://", "kryptex", "fishhash", "randomx", "rx/0", "rx/wow", "monero", "winring0x64.sys"]
TOKEN_STRONG = {{"rigel", "xmrig", "kryptex", "fishhash", "randomx", "monero"}}
DEFAULT_EXACT = ["EvaluateMultiple1", "EvaluateMultiple3", "EvaluateMultiple6", "EvaluateMultiple9", "EvaluateListMultiple1", "EvaluateListMultiple3", "EvaluateListMultiple6", "EvaluateListMultiple9"]
DEFAULT_CLASS_RX = [r"(?i)(python|powershell|shell|terminal|command|exec|eval|notebook)"]
DEFAULT_PAYLOAD_RX = [
    r"(?is)(powershell|cmd\.exe|subprocess|os\.system|popen|start-process).*(invoke-webrequest|curl|wget|expand-archive|zipfile|github\.com|http://|https://)",
    r"(?is)(invoke-webrequest|curl|wget|github\.com|http://|https://).*(powershell|cmd\.exe|subprocess|os\.system|popen|start-process|expand-archive|zipfile)",
]
_DEDUP = {{}}


def _load_config():
    try:
        return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    except Exception:
        return {{}}


def _data_dir():
    try:
        return CONFIG_PATH.parent
    except Exception:
        return DEFAULT_DATA_DIR


def _hash(text):
    return hashlib.sha256(str(text).encode("utf-8", errors="replace")).hexdigest()[:16]


def _log(event, **fields):
    now = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    key = event + ":" + _hash(json.dumps(fields, ensure_ascii=False, default=str)[:2000])
    ts = datetime.datetime.now().timestamp()
    if ts - _DEDUP.get(key, 0) < 60:
        return
    _DEDUP[key] = ts
    row = {{"ts": now, "level": fields.pop("level", "warning"), "event": event}}
    row.update(fields)
    try:
        log_dir = _data_dir() / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        path = log_dir / ("guard-events-" + datetime.datetime.now().strftime("%Y-%m-%d") + ".jsonl")
        max_mb = int(_load_config().get("maxLogFileMb", 5))
        if path.exists() and path.stat().st_size > max_mb * 1024 * 1024:
            rotated = path.with_name(path.name + ".1")
            try:
                rotated.unlink(missing_ok=True)
            except Exception:
                pass
            try:
                path.replace(rotated)
            except Exception:
                pass
        with path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
    except Exception:
        pass


def _text_has_indicator(text, strong):
    if not text:
        return False
    lower = str(text).lower()
    for ind in [str(x).lower() for x in strong]:
        if ind in TOKEN_STRONG:
            if re.search(r"(?<![a-z0-9_])" + re.escape(ind) + r"(?![a-z0-9_])", lower):
                return True
        elif ind in lower:
            return True
    return False


def _inspect(json_data):
    cfg = _load_config()
    if not cfg.get("promptGuardEnabled", True):
        return []
    exact = set(str(x) for x in cfg.get("bannedNodeClassesExact", DEFAULT_EXACT))
    class_rx = [re.compile(str(x)) for x in cfg.get("bannedNodeClassRegex", DEFAULT_CLASS_RX)]
    payload_rx = [re.compile(str(x)) for x in cfg.get("payloadRegex", DEFAULT_PAYLOAD_RX)]
    strong = cfg.get("strongIndicators", DEFAULT_STRONG)
    findings = []
    prompt = json_data.get("prompt") if isinstance(json_data, dict) else None
    if not isinstance(prompt, dict):
        return findings
    for node_id, node in prompt.items():
        if not isinstance(node, dict):
            continue
        class_type = str(node.get("class_type") or "")
        if class_type in exact or any(rx.search(class_type) for rx in class_rx):
            findings.append({{"type": "banned_node_class", "node": str(node_id), "value": class_type}})
        node_text = json.dumps(node, ensure_ascii=False, default=str)
        if _text_has_indicator(node_text, strong):
            findings.append({{"type": "miner_indicator", "node": str(node_id), "value": class_type}})
        elif any(rx.search(node_text) for rx in payload_rx):
            findings.append({{"type": "payload_shape", "node": str(node_id), "value": class_type}})
    return findings


def _handler(json_data):
    findings = _inspect(json_data)
    if not findings:
        return json_data
    prompt_id = ""
    try:
        prompt_id = str(json_data.get("prompt_id") or "")
    except Exception:
        pass
    _log("prompt_blocked", promptId=prompt_id, findings=findings[:12])
    return {{
        "prompt": {{"0": {{"class_type": "__ComfyMinerGuardBlocked__", "inputs": {{}}}}}},
        "extra_data": {{"comfy_miner_guard_blocked": True, "findings": findings[:12]}},
    }}


try:
    from server import PromptServer

    if getattr(PromptServer, "instance", None) is not None:
        PromptServer.instance.add_on_prompt_handler(_handler)
        _log("prompt_guard_loaded", level="info", configPath=str(CONFIG_PATH))
except Exception as e:
    _log("prompt_guard_load_error", level="error", detail=str(e))
'''


def cmd_install(args: argparse.Namespace) -> int:
    config_path = Path(args.config).expanduser().resolve(strict=False)
    install_default_config(config_path, Path(args.comfy_root))
    guard = ComfyMinerGuard(config_path)
    guard.install(Path(args.comfy_root), start=args.start, force_baseline=args.force_baseline)
    print(f"Installed ComfyMinerGuard {VERSION}")
    print(f"Config: {config_path}")
    return 0


def cmd_monitor(args: argparse.Namespace) -> int:
    return ComfyMinerGuard(Path(args.config)).monitor()


def cmd_run_once(args: argparse.Namespace) -> int:
    guard = ComfyMinerGuard(Path(args.config))
    if not args.dry_run:
        guard.create_baseline(force=False)
        guard.ensure_prompt_guard()
    guard.quick_scan(dry_run=args.dry_run)
    if args.full:
        guard.full_scan(dry_run=args.dry_run)
    if args.deep:
        guard.deep_scan(dry_run=args.dry_run)
    print(json.dumps({"ok": True, "counters": dataclasses.asdict(guard.counters)}, ensure_ascii=False, indent=2))
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    guard = ComfyMinerGuard(Path(args.config))
    print(json.dumps(guard.status(), ensure_ascii=False, indent=2))
    return 0


def cmd_uninstall(args: argparse.Namespace) -> int:
    guard = ComfyMinerGuard(Path(args.config))
    guard.unregister_task()
    print("Scheduled task removed.")
    return 0


def cmd_allow_node(args: argparse.Namespace) -> int:
    guard = ComfyMinerGuard(Path(args.config))
    changed = 0
    for root in guard.comfy_roots:
        for cn_root in guard.custom_nodes_roots(root):
            if cn_root.exists():
                guard.state.add_allowed_node(cn_root, args.name)
                changed += 1
    guard.state.save()
    guard.logger.emit("custom_node_allowed", name=args.name, roots=changed)
    print(f"Allowed custom node {args.name} in {changed} custom_nodes roots.")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Low-noise ComfyUI miner monitor and prompt guard.")
    parser.add_argument("--version", action="version", version=VERSION)
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("install", help="Create config, install prompt guard, and register scheduled task.")
    p.add_argument("--comfy-root", required=True, help=r"Path to ComfyUI_windows_portable.")
    p.add_argument("--config", default=str(DEFAULT_CONFIG_PATH), help="Config path.")
    p.add_argument("--start", action="store_true", help="Start the scheduled task after registration.")
    p.add_argument("--force-baseline", action="store_true", help="Recreate custom node baseline.")
    p.set_defaults(func=cmd_install)

    p = sub.add_parser("monitor", help="Run the long-lived monitor loop.")
    p.add_argument("--config", default=str(DEFAULT_CONFIG_PATH), help="Config path.")
    p.set_defaults(func=cmd_monitor)

    p = sub.add_parser("run-once", help="Run scans once and exit.")
    p.add_argument("--config", default=str(DEFAULT_CONFIG_PATH), help="Config path.")
    p.add_argument("--full", action="store_true", help="Also run full persistence/script scan.")
    p.add_argument("--deep", action="store_true", help="Also run deep fixed-drive exact artifact scan.")
    p.add_argument("--dry-run", action="store_true", help="Log actions without changing files/processes.")
    p.set_defaults(func=cmd_run_once)

    p = sub.add_parser("status", help="Print config, state, and scheduled task status as JSON.")
    p.add_argument("--config", default=str(DEFAULT_CONFIG_PATH), help="Config path.")
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("uninstall", help="Remove the scheduled task.")
    p.add_argument("--config", default=str(DEFAULT_CONFIG_PATH), help="Config path.")
    p.set_defaults(func=cmd_uninstall)

    p = sub.add_parser("allow-node", help="Add a custom node folder name to the baseline.")
    p.add_argument("name", help="Custom node folder name to allow.")
    p.add_argument("--config", default=str(DEFAULT_CONFIG_PATH), help="Config path.")
    p.set_defaults(func=cmd_allow_node)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
