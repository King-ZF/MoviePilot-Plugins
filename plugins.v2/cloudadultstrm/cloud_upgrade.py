"""Module 5: Direct 115 cloud upgrade (pure WebDAV, no STRM/NFO/Emby/hardlink).

Independently scans a user-configured 115 cloud directory, identifies real video files
and their version tags, matches a newer candidate file inside a dedicated temp receive
directory, and safely swaps files via WebDAV MOVE (old file goes to a backup directory).

Safety invariants:
- Never touches STRM / NFO / local files / Emby / Jellyfin / InodeIndex / AVdb by default.
- Path policy rejects '/', '..' traversal, and any overlap between target/temp/backup roots.
- MOVE never overwrites (pre-check + WebDAV Overwrite:F).
- Non-recursive directory DELETE is never used; no directory deletion at all.
- Old files are moved to the backup directory, never deleted.
- Dry-run is the default: only reads + plans + persists audit rows.
- Persistent state machine enables crash recovery and rollback (build-before-break).
"""
from __future__ import annotations

import json
import re
import sqlite3
import threading
import time
from datetime import datetime
from pathlib import PurePosixPath
from typing import Callable, Dict, Iterable, List, Optional, Tuple

from .sanitizer import (
    JUNK_EXT,
    PART_RE,
    SKIP_NAMES,
    VIDEO_EXT,
    is_junk_file,
    parent_is_code_folder,
    parse_code,
)

MAX_SCAN_DEPTH = 12
PROTECTED_DIR_NAMES = {"quarantine", "@eadir", "#recycle", "$recycle.bin"}
SIDECAR_DIR_NAMES = {"extrafanart", ".actors", "extrafanarts"}
DEFAULT_TARGET_KEYWORDS = "LTX,LTX破解"
DEFAULT_OLD_CRACK_KEYWORDS = "-U,-UC,-URC,-UCR,破解,无码,无码破解,UNCENSORED,LEAK"

# Task statuses
ST_UP_TO_DATE = "UP_TO_DATE"
ST_PENDING = "PENDING"            # upgradeable, waiting for a matching candidate
ST_READY = "READY"                # candidate ready, waiting for confirmation
ST_CONFIRMED = "CONFIRMED"        # confirmed, waiting for execution
ST_NEEDS_REVIEW = "NEEDS_REVIEW"  # ambiguous / conflict, manual decision required
ST_SKIP = "SKIP"                  # cannot/safely not process (see skip_reason)
ST_EXECUTING = "EXECUTING"        # in-flight cloud swap (see step)
ST_COMPLETED = "COMPLETED"
ST_FAILED = "FAILED"
ST_ROLLED_BACK = "ROLLED_BACK"
ST_ROLLBACK_FAILED = "ROLLBACK_FAILED"
ST_RESTORED = "RESTORED"

ACTIVE_STATUSES = (ST_EXECUTING,)
INFLIGHT_OR_DONE = (ST_EXECUTING, ST_COMPLETED, ST_RESTORED)

# Execution steps persisted inside EXECUTING rows for crash recovery
STEP_MOVE_OLD = "move_old"
STEP_MOVE_NEW = "move_new"
STEP_VERIFY = "verify"
STEP_ROLLBACK = "rollback"

SCHEMA_VERSION = 1


class CloudPathPolicyError(ValueError):
    """Raised when a configured directory or computed path violates safety boundaries."""


class CloudUpgradeError(RuntimeError):
    """Raised when a cloud upgrade step fails."""


# ---------------------------------------------------------------------------
# Path policy & tiny helpers (pure, unit-testable)
# ---------------------------------------------------------------------------

def normalize_cloud_path(raw: str) -> str:
    """Normalize a WebDAV POSIX path without ever silently resolving traversal.

    Raises CloudPathPolicyError for empty, NUL-containing, drive-letter or '..' paths.
    """
    text = str(raw or "").strip()
    if not text:
        raise CloudPathPolicyError("云端路径为空")
    if "\x00" in text or re.search(r"[\x01-\x1f]", text):
        raise CloudPathPolicyError(f"云端路径包含控制字符：{raw!r}")
    text = text.replace("\\", "/")
    if re.match(r"^[A-Za-z]:", text):
        raise CloudPathPolicyError(f"不接受 Windows 盘符路径：{raw!r}")
    parts = [p for p in text.split("/") if p not in ("", ".")]
    if any(p == ".." for p in parts):
        raise CloudPathPolicyError(f"云端路径禁止包含 '..'：{raw!r}")
    return "/" + "/".join(parts)


def is_within(path: str, root: str) -> bool:
    """True if normalized path equals root or is a strict descendant of root."""
    p = normalize_cloud_path(path)
    r = normalize_cloud_path(root)
    return p == r or p.startswith(r + "/")


def is_strict_descendant(path: str, root: str) -> bool:
    p = normalize_cloud_path(path)
    r = normalize_cloud_path(root)
    return p != r and p.startswith(r + "/")


def validate_cloud_upgrade_roots(target_root: str, temp_root: str, backup_root: str) -> Dict[str, str]:
    """Validate and normalize the three configured cloud roots.

    Rules:
    - All required; target must be at least depth 2 (never '/', '/115open', etc.)
    - No root may equal another or contain another (prevents rescanning temp/backup
      inside target and prevents backup/temp from swallowing the media library).
    """
    target = normalize_cloud_path(target_root)
    temp = normalize_cloud_path(temp_root)
    backup = normalize_cloud_path(backup_root)
    if len(PurePosixPath(target).parts) < 3:  # '/' + at least 2 segments
        raise CloudPathPolicyError(f"洗版目标目录过浅（禁止网盘根目录）：{target}")
    if len(PurePosixPath(temp).parts) < 3:
        raise CloudPathPolicyError(f"临时目录过浅（禁止网盘根目录）：{temp}")
    if len(PurePosixPath(backup).parts) < 3:
        raise CloudPathPolicyError(f"备份目录过浅（禁止网盘根目录）：{backup}")
    roots = {"target": target, "temp": temp, "backup": backup}
    names = list(roots.items())
    for i, (na, pa) in enumerate(names):
        for nb, pb in names[i + 1:]:
            if pa == pb:
                raise CloudPathPolicyError(f"{na} 与 {nb} 目录不能相同：{pa}")
            if is_within(pa, pb) or is_within(pb, pa):
                raise CloudPathPolicyError(f"{na} 与 {nb} 目录不能互相包含：{pa} / {pb}")
    return roots


def _split_relative(path: str, root: str) -> List[str]:
    p = normalize_cloud_path(path)
    r = normalize_cloud_path(root)
    if not is_strict_descendant(p, r):
        raise CloudPathPolicyError(f"路径不在允许根目录内：{path} (root={root})")
    rel = p[len(r):].lstrip("/")
    return [x for x in rel.split("/") if x]


def build_backup_path(orig_path: str, target_root: str, backup_root: str) -> str:
    """Preserve the old file's relative parent folder under the backup root."""
    rel_parts = _split_relative(orig_path, target_root)
    if not rel_parts:
        raise CloudPathPolicyError("原文件路径无效")
    return normalize_cloud_path(backup_root.rstrip("/") + "/" + "/".join(rel_parts))


# ---------------------------------------------------------------------------
# Version / filename inspection
# ---------------------------------------------------------------------------

def matches_any_keyword(filename: str, keywords: Iterable[str]) -> bool:
    """Token-aware keyword match (same semantics as ltx_upgrader.classify_movie_version)."""
    stem = PurePosixPath(filename).stem
    upper_stem = stem.upper()
    for kw in keywords:
        k = str(kw or "").strip()
        if not k:
            continue
        ku = k.upper()
        if ku.startswith("-"):
            bare = re.escape(ku.lstrip("-"))
            if re.search(rf"(?:^|[-_.\s]){bare}(?:$|[-_.\s])", upper_stem):
                return True
        else:
            if ku in upper_stem or k in stem:
                return True
    return False


def classify_cloud_version(
    filename: str,
    target_keywords: Iterable[str],
    old_crack_keywords: Iterable[str],
) -> str:
    """Return 'target' | 'old_crack' | 'censored'."""
    if matches_any_keyword(filename, target_keywords):
        return "target"
    if matches_any_keyword(filename, old_crack_keywords):
        return "old_crack"
    return "censored"


def is_multipart_name(filename: str) -> bool:
    return bool(PART_RE.search(PurePosixPath(filename).stem))


def derive_media_code(
    name: str,
    parent_names: Iterable[str],
    region: str = "JP",
    keep_tokens: Optional[Iterable[str]] = None,
) -> Optional[str]:
    code = parse_code(name, region)
    if code:
        return code
    for parent in reversed(list(parent_names)):
        code = parent_is_code_folder(parent, region, keep_tokens) or parse_code(parent, region)
        if code:
            return code
    return None


def _format_ts(ts: float) -> str:
    try:
        return datetime.fromtimestamp(float(ts)).strftime("%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError, OSError):
        return "-"


# ---------------------------------------------------------------------------
# Persistent job store (cloud_upgrade.db)
# ---------------------------------------------------------------------------

_TASK_COLUMNS = [
    "media_key", "target_root", "orig_path", "orig_parent", "orig_name",
    "orig_size", "orig_mtime", "orig_etag", "orig_version",
    "candidate_path", "candidate_size", "candidate_name",
    "backup_path", "new_path", "status", "step", "skip_reason", "detail",
    "attempts", "submitted_tid", "updated_at",
]


class CloudUpgradeStore:
    """SQLite state machine + audit store dedicated to the pure-cloud upgrader."""

    def __init__(self, db_path) -> None:
        from pathlib import Path

        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        con = sqlite3.connect(str(self.db_path), timeout=30)
        con.row_factory = sqlite3.Row
        return con

    def _init_db(self) -> None:
        with self._lock, self._connect() as con:
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS cu_tasks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    media_key TEXT NOT NULL DEFAULT '',
                    target_root TEXT NOT NULL,
                    orig_path TEXT NOT NULL,
                    orig_parent TEXT NOT NULL DEFAULT '',
                    orig_name TEXT NOT NULL DEFAULT '',
                    orig_size INTEGER NOT NULL DEFAULT 0,
                    orig_mtime REAL NOT NULL DEFAULT 0,
                    orig_etag TEXT NOT NULL DEFAULT '',
                    orig_version TEXT NOT NULL DEFAULT '',
                    candidate_path TEXT NOT NULL DEFAULT '',
                    candidate_size INTEGER NOT NULL DEFAULT 0,
                    candidate_name TEXT NOT NULL DEFAULT '',
                    backup_path TEXT NOT NULL DEFAULT '',
                    new_path TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL,
                    step TEXT NOT NULL DEFAULT '',
                    skip_reason TEXT NOT NULL DEFAULT '',
                    detail TEXT NOT NULL DEFAULT '',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    submitted_tid INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    UNIQUE(target_root, orig_path)
                )
                """
            )
            con.execute("CREATE INDEX IF NOT EXISTS idx_cu_status ON cu_tasks(status)")
            con.execute("CREATE INDEX IF NOT EXISTS idx_cu_media ON cu_tasks(media_key)")
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS cu_meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL DEFAULT ''
                )
                """
            )
            cur = con.execute("SELECT value FROM cu_meta WHERE key='schema_version'").fetchone()
            version = int(cur["value"]) if cur and str(cur["value"]).isdigit() else 0
            if version < SCHEMA_VERSION:
                existing = {r["name"] for r in con.execute("PRAGMA table_info(cu_tasks)")}
                for col, ddl in (
                    ("submitted_tid", "INTEGER NOT NULL DEFAULT 0"),
                    ("orig_etag", "TEXT NOT NULL DEFAULT ''"),
                    ("orig_mtime", "REAL NOT NULL DEFAULT 0"),
                ):
                    if col not in existing:
                        con.execute(f"ALTER TABLE cu_tasks ADD COLUMN {col} {ddl}")
                con.execute(
                    "INSERT INTO cu_meta(key, value) VALUES('schema_version', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (str(SCHEMA_VERSION),),
                )
            con.commit()

    # -- meta ------------------------------------------------------------
    def get_meta(self, key: str, default: str = "") -> str:
        with self._lock, self._connect() as con:
            row = con.execute("SELECT value FROM cu_meta WHERE key=?", (key,)).fetchone()
            return str(row["value"]) if row else default

    def set_meta(self, key: str, value: str) -> None:
        with self._lock, self._connect() as con:
            con.execute(
                "INSERT INTO cu_meta(key, value) VALUES(?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, str(value)),
            )
            con.commit()

    def set_paused(self, paused: bool) -> None:
        self.set_meta("paused", "1" if paused else "0")

    def is_paused(self) -> bool:
        return self.get_meta("paused", "0") == "1"

    # -- tasks -----------------------------------------------------------
    def upsert_scan_task(self, item: dict) -> Optional[dict]:
        """Insert or refresh one scanned video row without ever creating duplicates.

        Returns the resulting row (or None when an in-flight row was left untouched).
        """
        now = time.time()
        target_root = item["target_root"]
        orig_path = item["orig_path"]
        with self._lock, self._connect() as con:
            row = con.execute(
                "SELECT * FROM cu_tasks WHERE target_root=? AND orig_path=?",
                (target_root, orig_path),
            ).fetchone()
            if row is not None:
                status = str(row["status"] or "")
                # Never disturb in-flight or already-completed history rows.
                if status in (ST_EXECUTING, ST_COMPLETED, ST_RESTORED):
                    return None
                con.execute(
                    """
                    UPDATE cu_tasks SET
                        media_key=?, orig_parent=?, orig_name=?, orig_size=?, orig_mtime=?,
                        orig_etag=?, orig_version=?, candidate_path=?, candidate_size=?,
                        candidate_name=?, backup_path=?, new_path=?, status=?, step=?,
                        skip_reason=?, detail=?, updated_at=?
                    WHERE id=?
                    """,
                    (
                        item.get("media_key", ""),
                        item.get("orig_parent", ""),
                        item.get("orig_name", ""),
                        int(item.get("orig_size", 0) or 0),
                        float(item.get("orig_mtime", 0) or 0),
                        item.get("orig_etag", ""),
                        item.get("orig_version", ""),
                        item.get("candidate_path", ""),
                        int(item.get("candidate_size", 0) or 0),
                        item.get("candidate_name", ""),
                        item.get("backup_path", ""),
                        item.get("new_path", ""),
                        item.get("status", ST_SKIP),
                        item.get("step", ""),
                        item.get("skip_reason", ""),
                        item.get("detail", ""),
                        now,
                        int(row["id"]),
                    ),
                )
                con.commit()
                return dict(
                    con.execute("SELECT * FROM cu_tasks WHERE id=?", (int(row["id"]),)).fetchone()
                )
            cur = con.execute(
                """
                INSERT INTO cu_tasks
                    (media_key, target_root, orig_path, orig_parent, orig_name, orig_size,
                     orig_mtime, orig_etag, orig_version, candidate_path, candidate_size,
                     candidate_name, backup_path, new_path, status, step, skip_reason,
                     detail, attempts, submitted_tid, created_at, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    item.get("media_key", ""),
                    target_root,
                    orig_path,
                    item.get("orig_parent", ""),
                    item.get("orig_name", ""),
                    int(item.get("orig_size", 0) or 0),
                    float(item.get("orig_mtime", 0) or 0),
                    item.get("orig_etag", ""),
                    item.get("orig_version", ""),
                    item.get("candidate_path", ""),
                    int(item.get("candidate_size", 0) or 0),
                    item.get("candidate_name", ""),
                    item.get("backup_path", ""),
                    item.get("new_path", ""),
                    item.get("status", ST_SKIP),
                    item.get("step", ""),
                    item.get("skip_reason", ""),
                    item.get("detail", ""),
                    int(item.get("attempts", 0) or 0),
                    int(item.get("submitted_tid", 0) or 0),
                    now,
                    now,
                ),
            )
            con.commit()
            tid = int(cur.lastrowid)
            return dict(con.execute("SELECT * FROM cu_tasks WHERE id=?", (tid,)).fetchone())

    def get_task(self, task_id: int) -> Optional[dict]:
        with self._lock, self._connect() as con:
            row = con.execute("SELECT * FROM cu_tasks WHERE id=?", (int(task_id),)).fetchone()
            return dict(row) if row else None

    def update_task(self, task_id: int, **fields) -> None:
        safe = {k: v for k, v in fields.items() if k in _TASK_COLUMNS}
        if not safe:
            return
        safe["updated_at"] = time.time()
        cols = ", ".join(f"{k}=?" for k in safe)
        params = list(safe.values()) + [int(task_id)]
        with self._lock, self._connect() as con:
            con.execute(f"UPDATE cu_tasks SET {cols} WHERE id=?", params)
            con.commit()

    def list_tasks(
        self,
        statuses: Optional[Iterable[str]] = None,
        limit: int = 500,
        order: str = "updated_at DESC",
    ) -> List[dict]:
        sql = "SELECT * FROM cu_tasks"
        params: List = []
        if statuses:
            st = list(statuses)
            sql += " WHERE status IN (" + ",".join("?" for _ in st) + ")"
            params.extend(st)
        sql += f" ORDER BY {order} LIMIT ?"
        params.append(int(limit))
        with self._lock, self._connect() as con:
            rows = con.execute(sql, params).fetchall()
            return [dict(r) for r in rows]

    def counts_by_status(self) -> Dict[str, int]:
        with self._lock, self._connect() as con:
            rows = con.execute(
                "SELECT status, COUNT(*) AS cnt FROM cu_tasks GROUP BY status"
            ).fetchall()
            return {str(r["status"]): int(r["cnt"]) for r in rows}

    def count_scanned_total(self) -> int:
        with self._lock, self._connect() as con:
            row = con.execute("SELECT COUNT(*) AS cnt FROM cu_tasks").fetchone()
            return int(row["cnt"]) if row else 0

    def find_active_for_media(self, media_key: str, target_root: str, exclude_id: Optional[int] = None) -> Optional[dict]:
        if not media_key:
            return None
        with self._lock, self._connect() as con:
            rows = con.execute(
                "SELECT * FROM cu_tasks WHERE media_key=? AND target_root=? "
                "AND status IN (?, ?, ?, ?) ORDER BY id",
                (media_key.upper(), target_root, ST_READY, ST_CONFIRMED, ST_EXECUTING, ST_COMPLETED),
            ).fetchall()
            for r in rows:
                if exclude_id is None or int(r["id"]) != int(exclude_id):
                    return dict(r)
            return None

    def find_active_for_candidate(self, candidate_path: str, exclude_id: Optional[int] = None) -> Optional[dict]:
        with self._lock, self._connect() as con:
            rows = con.execute(
                "SELECT * FROM cu_tasks WHERE candidate_path=? "
                "AND status IN (?, ?, ?) ORDER BY id",
                (candidate_path, ST_READY, ST_CONFIRMED, ST_EXECUTING),
            ).fetchall()
            for r in rows:
                if exclude_id is None or int(r["id"]) != int(exclude_id):
                    return dict(r)
            return None


# ---------------------------------------------------------------------------
# Upgrader
# ---------------------------------------------------------------------------

class CloudScanReport:
    def __init__(self) -> None:
        self.total_files = 0
        self.video_files = 0
        self.non_video_files = 0
        self.up_to_date = 0
        self.pending = 0
        self.ready = 0
        self.needs_review = 0
        self.skipped = 0
        self.candidates_found = 0
        self.submitted_downloads = 0
        self.errors = 0
        self.events: List[dict] = []

    def to_dict(self) -> dict:
        return {
            "total_files": self.total_files,
            "video_files": self.video_files,
            "non_video_files": self.non_video_files,
            "up_to_date": self.up_to_date,
            "pending": self.pending,
            "ready": self.ready,
            "needs_review": self.needs_review,
            "skipped": self.skipped,
            "candidates_found": self.candidates_found,
            "submitted_downloads": self.submitted_downloads,
            "errors": self.errors,
        }


class CloudUpgrader:
    """Pure-WebDAV version upgrade engine with dry-run, backup and rollback."""

    def __init__(
        self,
        *,
        dav,
        store: CloudUpgradeStore,
        target_root: str,
        temp_root: str,
        backup_root: str,
        region: str = "JP",
        recursive: bool = True,
        target_keywords: str = DEFAULT_TARGET_KEYWORDS,
        old_crack_keywords: str = DEFAULT_OLD_CRACK_KEYWORDS,
        upgrade_censored: bool = True,
        upgrade_old_crack: bool = True,
        dry_run: bool = True,
        require_manual_confirm: bool = True,
        max_per_run: int = 5,
        request_interval: float = 0.0,
        task_timeout_sec: int = 900,
        breaker_threshold: int = 3,
        small_ad_mb: int = 40,
        extra_junk_keywords: Optional[Iterable[str]] = None,
        keep_tokens: Optional[Iterable[str]] = None,
        avdb=None,
        downloader: str = "clouddrive",
        submit_candidates: bool = False,
        logger_fn: Optional[Callable[[str], None]] = None,
        should_stop_fn: Optional[Callable[[], bool]] = None,
    ) -> None:
        self.dav = dav
        self.store = store
        self.region = (region or "JP").upper()
        if self.region not in ("JP", "EN", "CN", "GENERIC"):
            self.region = "JP"
        self.recursive = bool(recursive)
        self.target_kw = self._parse_tokens(target_keywords)
        self.old_crack_kw = self._parse_tokens(old_crack_keywords)
        self.upgrade_censored = bool(upgrade_censored)
        self.upgrade_old_crack = bool(upgrade_old_crack)
        self.dry_run = bool(dry_run)
        self.require_manual_confirm = bool(require_manual_confirm)
        self.max_per_run = max(1, int(max_per_run or 5))
        self.request_interval = max(0.0, float(request_interval or 0.0))
        self.task_timeout_sec = max(30, int(task_timeout_sec or 900))
        self.breaker_threshold = max(1, int(breaker_threshold or 3))
        self.small_ad_mb = max(0, int(small_ad_mb or 40))
        self.extra_junk_keywords = [k.strip() for k in (extra_junk_keywords or []) if str(k).strip()]
        self.keep_tokens = [k.strip() for k in (keep_tokens or []) if str(k).strip()]
        self.avdb = avdb
        self.downloader = (downloader or "clouddrive").strip()
        self.submit_candidates = bool(submit_candidates)
        self._log = logger_fn or (lambda msg: None)
        self._should_stop = should_stop_fn or (lambda: False)
        self.roots = validate_cloud_upgrade_roots(target_root, temp_root, backup_root)
        self.target_root = self.roots["target"]
        self.temp_root = self.roots["temp"]
        self.backup_root = self.roots["backup"]

    @staticmethod
    def _parse_tokens(raw) -> List[str]:
        if isinstance(raw, (list, tuple, set)):
            return [str(x).strip() for x in raw if str(x).strip()]
        return [t.strip() for t in str(raw or "").replace("，", ",").split(",") if t.strip()]

    def _pace(self) -> None:
        if self.request_interval > 0 and not self.dry_run:
            time.sleep(self.request_interval)

    # -- WebDAV helpers --------------------------------------------------
    def _stat(self, path: str) -> Optional[dict]:
        try:
            return self.dav.stat(path)
        except Exception as exc:
            self._log(f"[CloudUpgrade] STAT_FAIL {path}: {exc}")
            raise

    def _walk_videos(self, root: str, skip_roots: Iterable[str]) -> List[dict]:
        skip = [normalize_cloud_path(s) for s in skip_roots if s]
        files: List[dict] = []
        stack: List[Tuple[str, int]] = [(normalize_cloud_path(root), 0)]
        while stack:
            cur, depth = stack.pop()
            if self._should_stop():
                break
            if depth > MAX_SCAN_DEPTH:
                continue
            try:
                rows = self.dav.propfind(cur, depth="1")
            except Exception as exc:
                self._log(f"[CloudUpgrade] LIST_FAIL {cur}: {exc}")
                continue
            norm_cur = cur.rstrip("/")
            for row in rows:
                path = normalize_cloud_path(row.get("path") or "")
                if path.rstrip("/") == norm_cur:
                    continue
                if any(is_within(path, s) for s in skip):
                    continue
                name = row.get("name") or PurePosixPath(path).name
                if name in SKIP_NAMES or name.startswith("."):
                    continue
                if row.get("is_dir"):
                    low = name.lower()
                    if low in SIDECAR_DIR_NAMES or low in PROTECTED_DIR_NAMES:
                        continue
                    if self.recursive:
                        stack.append((path, depth + 1))
                    continue
                files.append(
                    {
                        "path": path,
                        "name": name,
                        "parent": str(PurePosixPath(path).parent),
                        "size": int(row.get("size") or 0),
                        "mtime": float(row.get("mtime") or 0),
                        "etag": str(row.get("etag") or ""),
                    }
                )
        return files

    def _move_no_overwrite(self, src: str, dest: str) -> None:
        """Pre-check destination absence, then server-enforced Overwrite:F MOVE + verify."""
        if self._stat(dest) is not None:
            raise CloudUpgradeError(f"目标已存在，禁止覆盖：{dest}")
        if self._stat(src) is None:
            raise CloudUpgradeError(f"源文件不存在：{src}")
        self._pace()
        self.dav.move_file(src, dest, dry_run=False)
        if self._stat(dest) is None:
            raise CloudUpgradeError(f"MOVE 后目标不可见：{dest}")
        if self._stat(src) is not None:
            raise CloudUpgradeError(f"MOVE 后源文件仍存在：{src}")

    # -- Test connection -------------------------------------------------
    def test_connection(self) -> dict:
        result = {"ok": True, "target": False, "temp": False, "backup": False, "detail": ""}
        for key, path in (("target", self.target_root), ("temp", self.temp_root), ("backup", self.backup_root)):
            try:
                info = self._stat(path)
                result[key] = bool(info and info.get("is_dir"))
            except Exception as exc:
                result["ok"] = False
                result["detail"] = f"{key} 检查失败：{exc}"
                return result
        if not result["target"]:
            result["ok"] = False
            result["detail"] = "目标目录不存在或不是目录"
        elif not result["temp"]:
            result["ok"] = False
            result["detail"] = "临时目录不存在或不是目录（可在扫描/替换时自动创建，请确认路径正确）"
        elif not result["backup"]:
            result["ok"] = False
            result["detail"] = "备份目录不存在或不是目录（可在替换时自动创建，请确认路径正确）"
        else:
            result["detail"] = "WebDAV 连接正常，三个目录均可访问"
        return result

    # -- Scan & plan -----------------------------------------------------
    def scan(self) -> CloudScanReport:
        report = CloudScanReport()
        self.store.set_meta("last_scan_at", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
        target_files = self._walk_videos(self.target_root, skip_roots=[self.temp_root, self.backup_root])
        temp_files = self._walk_videos(self.temp_root, skip_roots=[self.target_root, self.backup_root])
        report.total_files = len(target_files) + len(temp_files)

        # Candidate index (temp -> code -> [file])
        candidates: Dict[str, List[dict]] = {}
        for f in temp_files:
            parent_names = self._relative_parents(self.temp_root, f["path"])[:-1]
            code = derive_media_code(f["name"], parent_names, self.region, self.keep_tokens)
            if not code:
                continue
            if classify_cloud_version(f["name"], self.target_kw, self.old_crack_kw) != "target":
                continue
            if is_multipart_name(f["name"]):
                continue
            candidates.setdefault(code.upper(), []).append(f)
        report.candidates_found = sum(len(v) for v in candidates.values())

        # Pass 1: classify all video files in target
        records: List[dict] = []
        for f in target_files:
            ext = PurePosixPath(f["name"]).suffix.lower()
            if ext not in VIDEO_EXT:
                report.non_video_files += 1
                continue
            report.video_files += 1
            parent_names = self._relative_parents(self.target_root, f["path"])[:-1]
            code = derive_media_code(f["name"], parent_names, self.region, self.keep_tokens)
            rec = {
                "media_key": (code or "").upper(),
                "target_root": self.target_root,
                "orig_path": f["path"],
                "orig_parent": f["parent"],
                "orig_name": f["name"],
                "orig_size": f["size"],
                "orig_mtime": f["mtime"],
                "orig_etag": f["etag"],
                "orig_version": classify_cloud_version(f["name"], self.target_kw, self.old_crack_kw),
                "status": ST_PENDING,
                "skip_reason": "",
                "detail": "",
            }
            junk = is_junk_file(
                f["name"], ext, f["size"], code,
                region=self.region, small_ad_mb=self.small_ad_mb,
                extra_junk_keywords=self.extra_junk_keywords,
            )
            if junk:
                rec["status"] = ST_SKIP
                rec["skip_reason"] = "疑似广告或杂文件（不处理）"
            elif not code:
                rec["status"] = ST_SKIP
                rec["skip_reason"] = "无法解析媒体标识符"
            elif is_multipart_name(f["name"]):
                rec["status"] = ST_NEEDS_REVIEW
                rec["skip_reason"] = "多分段视频（PART/CD），需人工确认"
            records.append(rec)

        # Pass 2: group by code to detect multiple-file conflicts
        by_code: Dict[str, List[dict]] = {}
        for rec in records:
            if rec["media_key"]:
                by_code.setdefault(rec["media_key"], []).append(rec)

        for code, recs in by_code.items():
            if len(recs) <= 1:
                continue
            target_recs = [r for r in recs if r["orig_version"] == "target"]
            for r in recs:
                if r["status"] in (ST_SKIP, ST_NEEDS_REVIEW):
                    continue
                if target_recs:
                    if r["orig_version"] != "target":
                        r["status"] = ST_NEEDS_REVIEW
                        r["skip_reason"] = "同标识符已存在目标版本文件，旧版需人工确认清理"
                else:
                    r["status"] = ST_NEEDS_REVIEW
                    r["skip_reason"] = "同一标识符存在多个文件，需人工确认"

        # Pass 3: decide each row + candidate matching
        seen_codes_this_scan: Dict[str, str] = {}
        for rec in records:
            code = rec["media_key"]
            if rec["status"] == ST_SKIP:
                pass
            elif rec["status"] == ST_NEEDS_REVIEW:
                pass
            elif rec["orig_version"] == "target":
                rec["status"] = ST_UP_TO_DATE
                rec["detail"] = "已是目标版本"
            else:
                if rec["orig_version"] == "old_crack" and not self.upgrade_old_crack:
                    rec["status"] = ST_SKIP
                    rec["skip_reason"] = "按配置跳过老破解版"
                elif rec["orig_version"] == "censored" and not self.upgrade_censored:
                    rec["status"] = ST_SKIP
                    rec["skip_reason"] = "按配置跳过未破解版"
                else:
                    cands = candidates.get(code, [])
                    if not cands:
                        rec["status"] = ST_PENDING
                        rec["skip_reason"] = "未找到匹配的新版本候选文件"
                        rec["detail"] = "等待候选文件下载到临时目录"
                    elif len(cands) > 1:
                        rec["status"] = ST_NEEDS_REVIEW
                        rec["skip_reason"] = f"存在 {len(cands)} 个候选文件，需人工确认"
                    else:
                        cand = cands[0]
                        try:
                            self._plan_candidate(rec, cand)
                        except Exception as exc:
                            rec["status"] = ST_NEEDS_REVIEW
                            rec["skip_reason"] = f"候选校验失败：{exc}"
            # Dedup against an existing active task in the store (same media key)
            if code and rec["status"] in (ST_READY, ST_CONFIRMED):
                active = self.store.find_active_for_media(code, self.target_root)
                if active and active.get("orig_path") != rec["orig_path"]:
                    rec["status"] = ST_NEEDS_REVIEW
                    rec["skip_reason"] = "同一媒体标识已有进行中的替换任务，禁止重复执行"
                elif rec.get("candidate_path"):
                    busy = self.store.find_active_for_candidate(rec["candidate_path"])
                    if busy and busy.get("orig_path") != rec["orig_path"]:
                        rec["status"] = ST_NEEDS_REVIEW
                        rec["skip_reason"] = "候选文件已被其他任务占用，需人工确认"
                if rec["status"] in (ST_READY, ST_CONFIRMED) and code in seen_codes_this_scan:
                    rec["status"] = ST_NEEDS_REVIEW
                    rec["skip_reason"] = "同一媒体标识在本次扫描中出现重复任务"
                elif rec["status"] in (ST_READY, ST_CONFIRMED):
                    seen_codes_this_scan[code] = rec["orig_path"]

            # Persist row
            try:
                saved = self.store.upsert_scan_task(rec)
            except Exception as exc:
                report.errors += 1
                self._log(f"[CloudUpgrade] DB_ERR {rec.get('orig_path')}: {exc}")
                continue
            if rec["status"] == ST_UP_TO_DATE:
                report.up_to_date += 1
            elif rec["status"] == ST_PENDING:
                report.pending += 1
            elif rec["status"] in (ST_READY, ST_CONFIRMED):
                report.ready += 1
            elif rec["status"] == ST_NEEDS_REVIEW:
                report.needs_review += 1
            elif rec["status"] == ST_SKIP:
                report.skipped += 1
            if saved is None:
                continue
            report.events.append(
                {
                    "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "status": rec["status"],
                    "code": code,
                    "orig_path": rec["orig_path"],
                    "skip_reason": rec["skip_reason"],
                    "detail": rec["detail"] or rec["skip_reason"],
                }
            )

        # Optional: submit candidate downloads through configured AVdb client
        if self.avdb is not None and self.submit_candidates and not self.dry_run:
            report.submitted_downloads = self._submit_missing_candidates(report)

        self.store.set_meta("last_scan_summary", json.dumps(report.to_dict(), ensure_ascii=False))
        return report

    def _relative_parents(self, root: str, path: str) -> List[str]:
        try:
            return _split_relative(path, root)[:-1]
        except CloudPathPolicyError:
            return []

    def _plan_candidate(self, rec: dict, cand: dict) -> None:
        if not is_strict_descendant(cand["path"], self.temp_root):
            raise CloudPathPolicyError("候选文件不在临时目录内")
        dest = normalize_cloud_path(rec["orig_parent"] + "/" + cand["name"])
        if dest != rec["orig_path"] and self._stat(dest) is not None:
            raise CloudUpgradeError(f"目标目录已存在同名文件：{dest}")
        backup = build_backup_path(rec["orig_path"], self.target_root, self.backup_root)
        if self._stat(backup) is not None:
            raise CloudUpgradeError(f"备份目录已存在同名文件：{backup}")
        rec["candidate_path"] = cand["path"]
        rec["candidate_size"] = int(cand["size"] or 0)
        rec["candidate_name"] = cand["name"]
        rec["backup_path"] = backup
        rec["new_path"] = dest
        rec["status"] = ST_READY if self.require_manual_confirm else ST_CONFIRMED
        rec["skip_reason"] = ""
        rec["detail"] = (
            f"{'待人工确认' if self.require_manual_confirm else '已自动确认'}："
            f"拟将旧文件移入备份 {backup}，再将候选 {cand['name']} 移入 {rec['orig_parent']}"
        )

    def _submit_missing_candidates(self, report: CloudScanReport) -> int:
        submitted = 0
        pending_rows = self.store.list_tasks(statuses=(ST_PENDING,), limit=200)
        for row in pending_rows:
            if self._should_stop():
                break
            code = row.get("media_key") or ""
            if not code or int(row.get("submitted_tid") or 0) > 0:
                continue
            try:
                arts = self.avdb.search_ltx_by_number(code, ltx_keywords=self.target_kw)
                if not arts:
                    continue
                art = arts[0]
                self.avdb.submit_download(
                    tid=art["tid"], downloader=self.downloader, save_path=self.temp_root
                )
                submitted += 1
                self.store.update_task(
                    int(row["id"]),
                    submitted_tid=int(art["tid"]),
                    detail=f"已向 AVdb 提交候选下载（tid={art['tid']}）至临时目录，等待文件落盘",
                )
            except Exception as exc:
                report.errors += 1
                self._log(f"[CloudUpgrade] SUBMIT_FAIL {code}: {exc}")
        return submitted

    # -- Manual confirmation ---------------------------------------------
    def confirm_all_ready(self) -> int:
        rows = self.store.list_tasks(statuses=(ST_READY,), limit=1000)
        for row in rows:
            if row.get("candidate_path"):
                self.store.update_task(int(row["id"]), status=ST_CONFIRMED, detail="已人工确认，等待执行")
        return len(rows)

    # -- Execution -------------------------------------------------------
    def recover_interrupted(self, force: bool = False) -> dict:
        """Inspect EXECUTING rows after a crash and reconcile with live cloud state."""
        out = {"recovered": 0, "completed": 0, "rolled_back": 0, "needs_review": 0, "errors": 0}
        now = time.time()
        rows = self.store.list_tasks(statuses=(ST_EXECUTING,), limit=500)
        for row in rows:
            if self._should_stop():
                break
            age = now - float(row.get("updated_at") or 0)
            if not force and age < self.task_timeout_sec:
                continue
            try:
                result = self._recover_one(row)
                if result in ("completed", "rolled_back", "needs_review"):
                    out[result] += 1
                out["recovered"] += 1
            except Exception as exc:
                out["errors"] += 1
                self._log(f"[CloudUpgrade] RECOVER_ERR #{row['id']}: {exc}")
                self.store.update_task(
                    int(row["id"]),
                    status=ST_NEEDS_REVIEW,
                    skip_reason=f"崩溃恢复失败：{exc}",
                    detail="恢复前云端状态核验异常，已转入人工确认",
                )
        return out

    def _safe_stat(self, path: str) -> Optional[dict]:
        if not path:
            return None
        try:
            return self.dav.stat(path)
        except Exception:
            return None

    def _recover_one(self, row: dict) -> str:
        tid = int(row["id"])
        orig = row["orig_path"]
        backup = row.get("backup_path") or ""
        cand = row.get("candidate_path") or ""
        new = row.get("new_path") or ""
        step = row.get("step") or ""
        s_orig = self._safe_stat(orig)
        s_backup = self._safe_stat(backup) if backup else None
        s_cand = self._safe_stat(cand) if cand else None
        s_new = self._safe_stat(new) if new and new != orig else None

        # Case A: new file already landed where expected
        if new == orig:
            if s_backup and s_orig and not s_cand:
                if self._verify_sizes(row, s_orig):
                    self.store.update_task(
                        tid, status=ST_COMPLETED, step="done",
                        detail=f"重启恢复：确认新文件已就位，旧文件已备份至 {backup}",
                    )
                    return "completed"
            if s_backup and not s_orig and s_cand:
                self.store.update_task(tid, status=ST_CONFIRMED, step="", detail="重启恢复：旧文件已备份，继续执行新版移动")
                self._resume_from_backup(row)
                return "recovered"
        else:
            if s_backup and not s_orig and s_new and not s_cand:
                if self._verify_sizes(row, s_new):
                    self.store.update_task(
                        tid, status=ST_COMPLETED, step="done",
                        detail=f"重启恢复：确认新文件已就位，旧文件已备份至 {backup}",
                    )
                    return "completed"
            if s_backup and not s_orig and not s_new and s_cand:
                self.store.update_task(tid, status=ST_CONFIRMED, step="", detail="重启恢复：旧文件已备份，继续执行新版移动")
                self._resume_from_backup(row)
                return "recovered"

        # Case B: nothing was moved yet -> safely re-queue (no blind replay occurred)
        if s_orig and not s_backup and s_cand:
            new_status = ST_CONFIRMED if row.get("candidate_path") else ST_READY
            self.store.update_task(
                tid, status=new_status, step="",
                detail="重启恢复：核验原文件仍完好，重置于待执行状态（未盲目重放）",
            )
            return "recovered"

        # Case C: ambiguous / partial state -> manual review, never guess
        self.store.update_task(
            tid, status=ST_NEEDS_REVIEW, step=step,
            skip_reason="重启后发现中间状态不明确，需人工核验",
            detail=(
                f"原文件存在={bool(s_orig)} 备份存在={bool(s_backup)} "
                f"候选存在={bool(s_cand)} 新位置存在={bool(s_new)}"
            ),
        )
        return "needs_review"

    def _resume_from_backup(self, row: dict) -> None:
        """Continue moving candidate into place after verifying old is safely in backup."""
        tid = int(row["id"])
        cand = row["candidate_path"]
        new = row["new_path"]
        backup = row["backup_path"]
        try:
            self.store.update_task(tid, status=ST_EXECUTING, step=STEP_MOVE_NEW)
            if self._stat(new) is not None:
                raise CloudUpgradeError(f"目标位置已存在文件：{new}")
            self._move_no_overwrite(cand, new)
            self._finish_verify_and_complete(row)
        except Exception as exc:
            self._log(f"[CloudUpgrade] RECOVER_RESUME_FAIL #{tid}: {exc}")
            self._rollback(row, reason=f"恢复续执行失败：{exc}")

    def _verify_sizes(self, row: dict, stat_row: dict) -> bool:
        expected = int(row.get("candidate_size") or 0)
        actual = int(stat_row.get("size") or 0)
        if expected > 0 and actual > 0 and expected != actual:
            return False
        return True

    def _finish_verify_and_complete(self, row: dict) -> None:
        tid = int(row["id"])
        orig = row["orig_path"]
        new = row["new_path"]
        backup = row["backup_path"]
        s_new = self._stat(new)
        if s_new is None or s_new.get("is_dir"):
            raise CloudUpgradeError(f"验收失败：新文件不存在或不是文件 {new}")
        if not self._verify_sizes(row, s_new):
            raise CloudUpgradeError("验收失败：新文件大小与候选不一致")
        s_backup = self._stat(backup)
        if s_backup is None or s_backup.get("is_dir"):
            raise CloudUpgradeError(f"验收失败：备份文件不存在 {backup}")
        if new != orig and self._stat(orig) is not None:
            raise CloudUpgradeError("验收失败：旧文件位置仍有文件")
        self.store.update_task(
            tid,
            status=ST_COMPLETED,
            step="done",
            detail=f"替换完成：新文件 {new}，旧文件已备份至 {backup}",
            skip_reason="",
        )

    def execute(self, task_ids: Optional[Iterable[int]] = None, force: bool = False) -> dict:
        summary = {"executed": 0, "completed": 0, "failed": 0, "rolled_back": 0, "would_execute": 0, "paused": False, "breaker_tripped": False}
        if self.store.is_paused():
            summary["paused"] = True
            return summary
        self.recover_interrupted(force=force)
        statuses = (ST_CONFIRMED,) if self.require_manual_confirm else (ST_CONFIRMED, ST_READY)
        rows = self.store.list_tasks(statuses=statuses, limit=self.max_per_run * 4, order="updated_at ASC")
        if task_ids is not None:
            wanted = {int(i) for i in task_ids}
            rows = [r for r in rows if int(r["id"]) in wanted]
        consecutive_errors = 0
        for row in rows:
            if self._should_stop() or summary["executed"] >= self.max_per_run:
                break
            if self.store.is_paused():
                summary["paused"] = True
                break
            summary["executed"] += 1
            try:
                result = self.execute_task(row)
                if result == "dry":
                    summary["would_execute"] += 1
                elif result == "completed":
                    summary["completed"] += 1
                    consecutive_errors = 0
                elif result == "rolled_back":
                    summary["rolled_back"] += 1
                    consecutive_errors += 1
                else:
                    summary["failed"] += 1
                    consecutive_errors += 1
            except Exception as exc:
                summary["failed"] += 1
                consecutive_errors += 1
                self._log(f"[CloudUpgrade] EXEC_ERR #{row['id']}: {exc}")
            if consecutive_errors >= self.breaker_threshold:
                self.store.set_paused(True)
                summary["breaker_tripped"] = True
                break
        return summary

    def execute_task(self, row: dict) -> str:
        """Run the build-before-break swap for one CONFIRMED/READY row."""
        tid = int(row["id"])
        orig = normalize_cloud_path(row["orig_path"])
        backup = normalize_cloud_path(row["backup_path"])
        cand = normalize_cloud_path(row["candidate_path"])
        new = normalize_cloud_path(row["new_path"])

        # Path whitelist revalidation (defense against tampered DB rows)
        if not is_strict_descendant(orig, self.target_root):
            raise CloudPathPolicyError("原文件越界（不在目标目录内）")
        if not is_strict_descendant(backup, self.backup_root):
            raise CloudPathPolicyError("备份路径越界")
        if not is_strict_descendant(cand, self.temp_root):
            raise CloudPathPolicyError("候选路径越界")
        if PurePosixPath(new).parent != PurePosixPath(orig).parent:
            raise CloudPathPolicyError("新文件必须落在原文件父目录（不允许平铺搬家）")

        # Live preflight (read-only)
        s_orig = self._stat(orig)
        if s_orig is None or s_orig.get("is_dir"):
            self.store.update_task(tid, status=ST_FAILED, skip_reason="执行前核验：原文件不存在", detail="原文件已不存在或不是文件")
            return "failed"
        if self._verify_sizes({**row, "candidate_size": int(row.get("orig_size") or 0)}, s_orig) is False:
            self.store.update_task(tid, status=ST_NEEDS_REVIEW, skip_reason="原文件大小已变化", detail="原文件属性变化，需重新扫描确认")
            return "failed"
        s_cand = self._stat(cand)
        if s_cand is None or s_cand.get("is_dir"):
            self.store.update_task(tid, status=ST_PENDING, skip_reason="候选文件已不存在", detail="候选文件在临时目录中消失，等待重新准备")
            return "failed"
        if not self._verify_sizes(row, s_cand):
            self.store.update_task(tid, status=ST_NEEDS_REVIEW, skip_reason="候选文件大小变化", detail="候选文件大小与扫描时不一致")
            return "failed"
        if self._stat(backup) is not None:
            self.store.update_task(tid, status=ST_NEEDS_REVIEW, skip_reason="备份目标已存在", detail=f"备份目录已存在同名文件：{backup}")
            return "failed"
        if new != orig and self._stat(new) is not None:
            self.store.update_task(tid, status=ST_NEEDS_REVIEW, skip_reason="目标目录已存在同名文件", detail=f"禁止覆盖：{new}")
            return "failed"

        if self.dry_run:
            plan = (
                f"演练模式（未执行）：① MOVE {orig} → {backup}；② MOVE {cand} → {new}；"
                "③ 核验新文件存在且大小一致，旧文件留备份"
            )
            self.store.update_task(tid, detail=plan, step="planned")
            self._log(f"[CloudUpgrade] DRY_PLAN #{tid} {plan}")
            return "dry"

        # Step 1: move old file to backup
        self.store.update_task(
            tid, status=ST_EXECUTING, step=STEP_MOVE_OLD, attempts=int(row.get("attempts") or 0) + 1,
            backup_path=backup, new_path=new,
            detail=f"开始替换：正在将旧文件移入备份 {backup}",
        )
        try:
            self._move_no_overwrite(orig, backup)
            self.store.update_task(tid, step=STEP_MOVE_NEW, detail="旧文件已移入备份，正在移入新文件")
            if self._stat(new) is not None:
                raise CloudUpgradeError(f"目标位置已存在文件：{new}")
            self._move_no_overwrite(cand, new)
            self.store.update_task(tid, step=STEP_VERIFY, detail="新文件已移入，正在验收")
            self._finish_verify_and_complete({**row, "new_path": new, "backup_path": backup})
            self._log(f"[CloudUpgrade] COMPLETED #{tid} {orig} -> {new} (backup={backup})")
            return "completed"
        except Exception as exc:
            self._log(f"[CloudUpgrade] FAIL #{tid}: {exc}")
            rollback_ok = self._rollback(
                {**row, "new_path": new, "backup_path": backup, "candidate_path": cand},
                reason=str(exc),
            )
            return "rolled_back" if rollback_ok else "failed"

    def _rollback(self, row: dict, reason: str = "") -> bool:
        """Best-effort restore: move new file back to temp, then backup back to original path."""
        tid = int(row["id"])
        orig = normalize_cloud_path(row["orig_path"])
        backup = normalize_cloud_path(row["backup_path"])
        cand = normalize_cloud_path(row["candidate_path"])
        new = normalize_cloud_path(row["new_path"])
        self.store.update_task(tid, status=ST_EXECUTING, step=STEP_ROLLBACK, detail=f"执行回滚：{reason}")
        try:
            s_new = self._stat(new)
            s_cand = self._stat(cand)
            s_backup = self._stat(backup)
            s_orig = self._stat(orig)

            # Move the landed new file back to temp (only when it occupies a different-orig slot or orig is new)
            if s_new is not None and not s_orig:
                # For new == orig, s_new is None because s_orig is checked separately; handled below
                pass
            if new != orig and s_new is not None:
                if s_cand is not None:
                    raise CloudUpgradeError(f"回滚冲突：候选位置已存在文件 {cand}")
                self._move_no_overwrite(new, cand)
                s_new = None
                s_cand = self._stat(cand)
            if new == orig:
                # When new == orig, the file currently at orig may be the new version (if backup exists)
                if s_orig is not None and (s_backup is not None or s_cand is None):
                    # new landed at orig path; move it back to temp candidate path
                    if s_cand is not None:
                        raise CloudUpgradeError(f"回滚冲突：候选位置已存在文件 {cand}")
                    self._move_no_overwrite(orig, cand)
                    s_orig = self._stat(orig)
                    s_cand = self._stat(cand)

            # Restore backup -> orig
            if s_backup is not None and s_orig is None:
                self._move_no_overwrite(backup, orig)
                s_orig = self._stat(orig)
                s_backup = self._stat(backup)

            if s_orig is not None and s_backup is None:
                self.store.update_task(
                    tid, status=ST_ROLLED_BACK, step="",
                    skip_reason=f"已回滚：{reason}" if reason else "已回滚",
                    detail="回滚成功：旧文件已恢复至原位置，新文件已退回临时目录",
                )
                self._log(f"[CloudUpgrade] ROLLED_BACK #{tid} {orig}")
                return True
            raise CloudUpgradeError(
                f"回滚后状态不完整：原位置存在={bool(s_orig)} 备份存在={bool(s_backup)}"
            )
        except Exception as exc:
            self.store.update_task(
                tid, status=ST_ROLLBACK_FAILED,
                skip_reason=f"回滚失败：{exc}",
                detail=f"原操作失败原因：{reason}；回滚失败，需人工处理备份文件 {backup}",
            )
            self._log(f"[CloudUpgrade] ROLLBACK_FAILED #{tid}: {exc}")
            return False

    # -- Restore backup (manual) ------------------------------------------
    def restore_backup(self, task_id: int) -> dict:
        """Restore a backed-up old file back to its original location (manual action)."""
        row = self.store.get_task(int(task_id))
        if not row:
            return {"ok": False, "detail": f"找不到任务 #{task_id}"}
        if row.get("status") not in (ST_COMPLETED, ST_ROLLED_BACK, ST_ROLLBACK_FAILED, ST_RESTORED):
            return {"ok": False, "detail": f"任务状态 {row.get('status')} 不允许恢复备份"}
        orig = normalize_cloud_path(row["orig_path"])
        backup = normalize_cloud_path(row.get("backup_path") or "")
        cand = normalize_cloud_path(row.get("candidate_path") or "") if row.get("candidate_path") else ""
        new = normalize_cloud_path(row.get("new_path") or orig)
        if not is_strict_descendant(backup, self.backup_root) or not is_strict_descendant(orig, self.target_root):
            return {"ok": False, "detail": "路径边界校验失败"}
        if self.dry_run:
            return {"ok": True, "dry": True, "detail": "演练模式：未执行备份恢复"}
        tid = int(row["id"])
        try:
            s_backup = self._stat(backup)
            if s_backup is None:
                return {"ok": False, "detail": f"备份文件不存在：{backup}"}
            if cand and not is_strict_descendant(cand, self.temp_root):
                return {"ok": False, "detail": "候选回退路径越界"}
            # Move the new version out of the way first (back to temp candidate slot, or vacate orig path)
            if new == orig:
                if self._stat(orig) is not None:
                    if not cand or self._stat(cand) is not None:
                        return {"ok": False, "detail": "新文件仍占用原位置且临时候选位置不可用，请人工处理"}
                    self._move_no_overwrite(orig, cand)
            elif self._stat(new) is not None:
                if not cand or self._stat(cand) is not None:
                    return {"ok": False, "detail": "新文件仍在目标目录且临时候选位置不可用，请人工处理"}
                self._move_no_overwrite(new, cand)
            if self._stat(orig) is not None:
                return {"ok": False, "detail": f"原位置仍存在文件，无法恢复旧文件：{orig}"}
            self._move_no_overwrite(backup, orig)
            self.store.update_task(
                tid, status=ST_RESTORED, step="",
                detail=f"已从备份恢复旧文件至原位置 {orig}（新版已退回临时目录）",
            )
            return {"ok": True, "detail": f"已恢复：{backup} → {orig}"}
        except Exception as exc:
            return {"ok": False, "detail": f"恢复失败：{exc}"}
