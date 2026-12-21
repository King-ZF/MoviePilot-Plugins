"""Shared test helpers: in-memory Mock WebDAV, Mock AVdb, and MoviePilot stubs.

No third-party dependencies; run with: python3.12 -m unittest discover -s tests -v
"""
from __future__ import annotations

import os
import sys
import tempfile
import types
from pathlib import Path, PurePosixPath
from typing import Callable, Dict, List, Optional

REPO_ROOT = Path(__file__).resolve().parent.parent
REPO_PARENT = REPO_ROOT.parent


class WebDAVError(RuntimeError):
    pass


def ensure_namespace_package(name: str = "cloudadultstrm") -> None:
    """Register the plugin directory as a namespace package without executing __init__.py."""
    if name in sys.modules:
        return
    pkg = types.ModuleType(name)
    pkg.__path__ = [str(REPO_ROOT)]  # type: ignore[attr-defined]
    sys.modules[name] = pkg


class MockDAV:
    """In-memory stand-in for WebDAVClient with injectable failures."""

    def __init__(self) -> None:
        self.fs: Dict[str, dict] = {"/": {"is_dir": True, "size": 0}}
        self.propfind_fail: Optional[Callable[[str], bool]] = None
        self.move_fail: Optional[Callable[[str, str], bool]] = None
        self.propfind_calls: List[tuple] = []
        self.move_calls: List[tuple] = []

    # -- helpers ---------------------------------------------------------
    @staticmethod
    def _norm(path: str) -> str:
        text = "/" + "/".join(p for p in str(path).split("/") if p)
        return "/" if text == "/" else text.rstrip("/")

    def add_dir(self, path: str) -> None:
        p = self._norm(path)
        cur = ""
        for part in [x for x in p.split("/") if x]:
            cur += "/" + part
            self.fs.setdefault(cur, {"is_dir": True, "size": 0})

    def add_file(self, path: str, size: int = 1024, mtime: float = 0.0, etag: str = "") -> None:
        p = self._norm(path)
        self.add_dir(str(PurePosixPath(p).parent))
        self.fs[p] = {"is_dir": False, "size": int(size), "mtime": float(mtime), "etag": etag}

    def _children(self, path: str) -> List[str]:
        p = self._norm(path)
        prefix = "/" if p == "/" else p + "/"
        out = []
        for k in sorted(self.fs):
            if k == p or not k.startswith(prefix):
                continue
            rest = k[len(prefix):]
            if "/" not in rest:
                out.append(k)
        return out

    # -- WebDAVClient-compatible API ------------------------------------
    def propfind(self, path: str, depth: str = "1") -> List[dict]:
        self.propfind_calls.append((path, depth))
        if self.propfind_fail and self.propfind_fail(path):
            raise WebDAVError(f"HTTP 401 PROPFIND {path}")
        p = self._norm(path)
        if p not in self.fs:
            return []
        rows = []
        nodes = [p]
        if depth == "1" and self.fs[p].get("is_dir"):
            nodes.extend(self._children(p))
        for n in nodes:
            entry = self.fs[n]
            rows.append(
                {
                    "path": n,
                    "name": n.rsplit("/", 1)[-1],
                    "is_dir": bool(entry.get("is_dir")),
                    "size": int(entry.get("size") or 0),
                    "mtime": float(entry.get("mtime") or 0),
                    "etag": str(entry.get("etag") or ""),
                }
            )
        return rows

    def stat(self, path: str) -> Optional[dict]:
        norm = self._norm(path)
        for row in self.propfind(norm, depth="0"):
            if row["path"] == norm:
                return row
        return None

    def exists(self, path: str) -> bool:
        return self._norm(path) in self.fs

    def mkcol(self, path: str, stop_roots: Optional[set] = None) -> None:
        if self._norm(path) not in self.fs:
            self.add_dir(path)

    def move_file(self, src: str, dest: str, dry_run: bool = False) -> bool:
        s = self._norm(src)
        d = self._norm(dest)
        if dry_run:
            return True
        self.move_calls.append((s, d))
        if s not in self.fs:
            raise WebDAVError(f"MOVE source missing: {s}")
        if self.fs[s].get("is_dir"):
            raise WebDAVError(f"MOVE directory unsupported in mock: {s}")
        if self.move_fail and self.move_fail(s, d):
            raise WebDAVError(f"MOVE failed HTTP 500: {s} -> {d}")
        if d in self.fs:
            raise WebDAVError(f"MOVE failed HTTP 412 (Overwrite:F): {d}")
        self.add_dir(str(PurePosixPath(d).parent))
        self.fs[d] = self.fs.pop(s)
        return True

    def delete_file_with_size(self, path: str, dry_run: bool = False):
        p = self._norm(path)
        entry = self.fs.get(p)
        if entry is None:
            return False, 0
        if entry.get("is_dir"):
            raise WebDAVError(f"SAFETY REFUSAL: attempted directory DELETE on {path}")
        if dry_run:
            return True, int(entry.get("size") or 0)
        self.fs.pop(p)
        return True, int(entry.get("size") or 0)

    def delete_file(self, path: str, dry_run: bool = False) -> bool:
        deleted, _ = self.delete_file_with_size(path, dry_run=dry_run)
        return deleted

    def delete_empty_dir(self, path: str, allowed_root: str, dry_run: bool = False) -> bool:
        p = self._norm(path)
        r = self._norm(allowed_root)
        if not r or r == "/" or p == r or not p.startswith(r + "/"):
            raise WebDAVError(f"SAFETY REFUSAL: empty-dir DELETE outside allowed root: {path}")
        entry = self.fs.get(p)
        if entry is None or not entry.get("is_dir"):
            return False
        if self._children(p):
            return False
        if dry_run:
            return True
        self.fs.pop(p)
        return True


class MockAVdb:
    def __init__(self, articles: Optional[Dict[str, List[dict]]] = None) -> None:
        self.articles = {k.upper(): v for k, v in (articles or {}).items()}
        self.submitted: List[dict] = []

    def search_ltx_by_number(self, number: str, ltx_keywords=None) -> List[dict]:
        return list(self.articles.get(str(number).upper(), []))

    def submit_download(self, tid: int, downloader: str, save_path: str) -> dict:
        self.submitted.append({"tid": tid, "downloader": downloader, "save_path": save_path})
        return {"ok": True}


def install_moviepilot_stubs() -> None:
    """Install minimal app.* / apscheduler stubs so the plugin module can be imported."""
    if "app" in sys.modules:
        return

    app = types.ModuleType("app")
    schemas = types.ModuleType("app.schemas")

    class WebhookEventInfo:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    schemas.WebhookEventInfo = WebhookEventInfo

    types_mod = types.ModuleType("app.schemas.types")

    class EventType:
        WebhookMessage = "WebhookMessage"

    class MessageType:
        Plugin = "Plugin"
        Organize = "Organize"
        MediaServer = "MediaServer"
        Download = "Download"
        Manual = "Manual"
        Other = "Other"

    types_mod.EventType = EventType
    types_mod.MessageType = MessageType
    types_mod.NotificationChannel = None

    plugins_mod = types.ModuleType("app.plugins")

    class _PluginBase:
        _test_data_dir: Optional[str] = None

        def __init__(self):
            self._data: Dict[str, object] = {}
            self._saved_config: Dict[str, object] = {}
            self._messages: List[dict] = []

        def get_data_path(self):
            base = self._test_data_dir or tempfile.mkdtemp(prefix="mp-plugin-")
            Path(base).mkdir(parents=True, exist_ok=True)
            return base

        def get_data(self, key, default=None):
            return self._data.get(key, default)

        def save_data(self, key, value):
            self._data[key] = value

        def update_config(self, config):
            self._saved_config = dict(config or {})

        def post_message(self, **kwargs):
            self._messages.append(kwargs)

    plugins_mod._PluginBase = _PluginBase

    sdk = types.ModuleType("app.sdk")
    events_mod = types.ModuleType("app.sdk.events")

    class Event:
        def __init__(self, event_data=None):
            self.event_data = event_data

    class _EventManager:
        def register(self, *args, **kwargs):
            def deco(fn):
                return fn

            return deco

    events_mod.Event = Event
    events_mod.eventmanager = _EventManager()

    logging_mod = types.ModuleType("app.sdk.logging")

    class _Logger:
        def info(self, msg):
            pass

        def warning(self, msg):
            pass

        def error(self, msg):
            pass

    logging_mod.logger = _Logger()

    aps = types.ModuleType("apscheduler")
    triggers = types.ModuleType("apscheduler.triggers")
    cron = types.ModuleType("apscheduler.triggers.cron")

    class CronTrigger:
        def __init__(self, expr: str = ""):
            self.expr = expr

        @classmethod
        def from_crontab(cls, expr: str):
            return cls(expr)

    cron.CronTrigger = CronTrigger

    for name, mod in {
        "app": app,
        "app.schemas": schemas,
        "app.schemas.types": types_mod,
        "app.plugins": plugins_mod,
        "app.sdk": sdk,
        "app.sdk.events": events_mod,
        "app.sdk.logging": logging_mod,
        "apscheduler": aps,
        "apscheduler.triggers": triggers,
        "apscheduler.triggers.cron": cron,
    }.items():
        sys.modules[name] = mod


def load_plugin_class():
    """Import the real plugin package (executes __init__.py) with stubs installed."""
    install_moviepilot_stubs()
    if str(REPO_PARENT) not in sys.path:
        sys.path.insert(0, str(REPO_PARENT))
    # Remove namespace shim so the real package executes __init__.py
    if "cloudadultstrm" in sys.modules and not hasattr(sys.modules["cloudadultstrm"], "__file__"):
        del sys.modules["cloudadultstrm"]
    import importlib

    mod = importlib.import_module("cloudadultstrm")
    return mod.CloudAdultStrm
