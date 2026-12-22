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
import urllib.parse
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

MAX_SCAN_DEPTH = 20
PROTECTED_DIR_NAMES = {"quarantine", "@eadir", "#recycle", "$recycle.bin"}
SIDECAR_DIR_NAMES = {"extrafanart", "extrafanarts", ".actors"}
# Built-in excluded directory names (case-insensitive): trailers, art assets, previews.
DEFAULT_EXCLUDE_DIR_NAMES = {
    "trailers", "trailer", "backdrops", "backdrop", "extrafanart", "extrafanarts",
    ".actors", "preview", "previews", "sample", "samples", "behind the scenes",
    "behind_the_scenes", "花絮", "预告", "预告片", "海报", "剧照",
} | PROTECTED_DIR_NAMES | SIDECAR_DIR_NAMES
SUBTITLE_EXT = {".srt", ".ass", ".ssa", ".vtt", ".sub", ".idx"}
INCOMPLETE_SUFFIXES = (
    ".part", ".tmp", ".crdownload", ".download", ".aria2", ".!qb", ".bc!",
)
NEW_VIDEO_TAG = "LTX"
CN_SUB_MARK_RE = re.compile(
    r"(?:^|[-_.\s])(?:C|CH|CHS|CHT|CHI|ZH|ZHS|ZHT|CN|SC|TC|SUB|"
    r"中字|中文字幕|中文|字幕|简|繁|简体|繁体)(?=$|[-_.\s])",
    re.I,
)
SUB_TAG_TOKENS = {
    "c", "ch", "chs", "cht", "chi", "zh", "zhs", "zht", "cn", "sc", "tc", "sub",
    "en", "eng", "jpn", "ja", "jap", "kor", "ko", "default", "forced", "sdh",
    "中字", "中文字幕", "中文", "字幕", "简", "繁", "简体", "繁体",
}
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
STEP_SUBTITLES = "subtitles"
STEP_ROLLBACK = "rollback"

SCHEMA_VERSION = 2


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


def normalize_config_cloud_path(raw: str, dav_root_prefix: str = "") -> str:
    """Normalize a user-configured cloud path into a WebDAV request path.

    - Accepts full WebDAV URLs, percent-encoded Chinese/spaces, and Windows slashes.
    - Strips an accidental '/dav' base path so it is never duplicated.
    - If the CD2 WebDAV root is mapped to a cloud folder (e.g. /115open), the
      configured ``dav_root_prefix`` is stripped once from full CD2 native paths,
      so both '/115open/云下载/x' and '/云下载/x' resolve to the same WebDAV path.
    """
    text = str(raw or "").strip()
    if not text:
        raise CloudPathPolicyError("云端路径为空")
    if re.match(r"^https?://", text, re.I):
        text = urllib.parse.unquote(urllib.parse.urlparse(text).path or "")
    elif "%" in text:
        text = urllib.parse.unquote(text)
    text = text.replace("\\", "/")
    if text == "/dav" or text.startswith("/dav/"):
        text = text[4:] or "/"
    p = normalize_cloud_path(text)
    prefix = str(dav_root_prefix or "").strip()
    if prefix:
        pre = normalize_cloud_path(prefix)
        if pre != "/" and (p == pre or p.startswith(pre + "/")):
            p = p[len(pre):] or "/"
    return p


def internal_to_cd2_path(path: str, cd2_root_prefix: str = "/115open") -> str:
    """Convert an internal WebDAV path (relative to WebDAV root) to CD2 native path.

    Never doubles an already-present CD2 root prefix.
    """
    p = normalize_cloud_path(path)
    c = str(cd2_root_prefix or "").strip()
    if not c:
        return p
    cp = normalize_cloud_path(c)
    if cp == "/":
        return p
    if p == cp or p.startswith(cp + "/"):
        return p
    return normalize_cloud_path(cp + "/" + p.lstrip("/"))


def to_cd2_path(path: str, dav_root_prefix: str = "", cd2_root_prefix: str = "/115open") -> str:
    """Convert a configured/WebDAV path into the full CD2 native path."""
    return internal_to_cd2_path(normalize_config_cloud_path(path, dav_root_prefix), cd2_root_prefix)


def to_avdb_save_path(
    dav_path: str,
    dav_root_prefix: str = "",
    cd2_root_prefix: str = "/115open",
    cd2_token_root: str = "",
) -> str:
    """Build the AVdb CloudDrive2 save_path argument.

    CloudDrive2 API tokens may be confined to a root_dir (CD2 API Token settings).
    AVdb passes save_path to that token, and CD2 joins it under root_dir, so a full
    /115open/... path would be duplicated (e.g. root/root/...). When the token root
    is configured we strip it and pass a token-relative path; otherwise we keep the
    full CD2 native path for backwards compatibility.
    """
    full = to_cd2_path(dav_path, dav_root_prefix, cd2_root_prefix)
    token = str(cd2_token_root or "").strip()
    if not token:
        return full
    token_norm = normalize_config_cloud_path(token, "")
    if token_norm == "/":
        return full
    if full != token_norm and not full.startswith(token_norm + "/"):
        raise CloudPathPolicyError(
            f"云端临时目录不在 CD2 API Token 根目录内：{full}（Token 根目录：{token_norm}）"
        )
    rel = full[len(token_norm):].lstrip("/")
    if not rel:
        raise CloudPathPolicyError("云端临时目录不能等于 CD2 API Token 根目录")
    return "/" + rel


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


def resolve_exclude_dirs(
    target_root: str,
    raw_entries: Iterable[str],
    dav_root_prefix: str = "",
) -> List[str]:
    """Resolve configured exclude dirs (multi-line/comma) into strict descendants of target_root.

    Accepts:
    - absolute WebDAV paths under target_root
    - paths relative to target_root (e.g. '日本-LTX' or '日本-LTX/子目录')
    - '<target_basename>/<subdir>' (e.g. '日本-1080/日本-LTX' when target ends with 日本-1080)
    Entries must stay strictly inside target_root; the target root or its ancestors are rejected.
    """
    target = normalize_cloud_path(target_root)
    target_parts = [x for x in target.strip("/").split("/") if x]
    out: List[str] = []
    seen = set()
    for raw in raw_entries or []:
        if raw is None:
            continue
        for piece in re.split(r"[\r\n,，;；]+", str(raw)):
            entry = piece.strip()
            if not entry or entry.startswith("#"):
                continue
            is_abs = (
                entry.startswith("/")
                or entry.startswith("\\")
                or bool(re.match(r"^https?://", entry, re.I))
            )
            p = normalize_config_cloud_path(entry, dav_root_prefix)
            if p == "/" or p == target or is_within(target, p):
                raise CloudPathPolicyError(f"排除目录不能是网盘根目录、目标目录本身或其上级：{entry}")
            if is_strict_descendant(p, target):
                resolved = p
            elif is_abs:
                raise CloudPathPolicyError(f"绝对路径排除目录不在目标目录内：{entry}")
            else:
                rel_parts = [x for x in p.strip("/").split("/") if x]
                if (
                    len(rel_parts) > 1
                    and target_parts
                    and rel_parts[0] == target_parts[-1]
                ):
                    candidate = normalize_cloud_path(target + "/" + "/".join(rel_parts[1:]))
                else:
                    candidate = normalize_cloud_path(target + "/" + "/".join(rel_parts))
                if not is_strict_descendant(candidate, target):
                    raise CloudPathPolicyError(f"排除目录必须位于目标目录内部：{entry}")
                resolved = candidate
            if resolved not in seen:
                seen.add(resolved)
                out.append(resolved)
    return out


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


def inspect_media_code(
    name: str,
    parent_names: Iterable[str],
    region: str = "JP",
    keep_tokens: Optional[Iterable[str]] = None,
) -> Tuple[Optional[str], str]:
    """Resolve code from filename first, then parent directories.

    Returns (code, conflict_reason). If the filename code and the nearest parent
    directory code both exist and disagree, returns (None, conflict_reason) so the
    caller can skip the file and record why.
    """
    file_code = parse_code(name, region)
    parent_code: Optional[str] = None
    parent_source = ""
    for parent in reversed(list(parent_names)):
        code = parent_is_code_folder(parent, region, keep_tokens) or parse_code(parent, region)
        if code:
            parent_code = code
            parent_source = parent
            break
    if file_code and parent_code and file_code.upper() != parent_code.upper():
        return None, (
            f"文件名标识符 {file_code} 与父目录标识符 {parent_code}"
            f"（{parent_source}）冲突"
        )
    return (file_code or parent_code), ""


def build_new_video_name(
    code: str,
    candidate_name: str,
    has_chinese_sub: bool = False,
    fallback_name: str = "",
) -> str:
    """Canonical new-version filename: 番号-LTX.ext / 番号-LTX-C.ext."""
    ext = PurePosixPath(candidate_name).suffix
    if ext.lower() not in VIDEO_EXT:
        ext = PurePosixPath(fallback_name).suffix
    if ext.lower() not in VIDEO_EXT:
        ext = ".mp4"
    tag = f"{NEW_VIDEO_TAG}-C" if has_chinese_sub else NEW_VIDEO_TAG
    return f"{str(code).strip().upper()}-{tag}{ext}"


def _is_subtitle_tag_token(token: str) -> bool:
    t = str(token or "").strip().casefold()
    if not t:
        return False
    if any(ch.isdigit() for ch in t):
        return False
    if t in {"ltx", "leak", "uncensored", "hack", "crack", "破解", "无码"}:
        return False
    if t in SUB_TAG_TOKENS:
        return True
    if t in {"english", "chinese", "japanese", "subtitle"}:
        return True
    return bool(re.fullmatch(r"[a-z]{2,3}(?:-[a-z]{2,4})?", t))


def subtitle_matches_video(video_name: str, subtitle_name: str) -> bool:
    """True only when an external subtitle is clearly associated with the video.

    Clear association = exact same stem, or same stem plus language/type tokens
    (e.g. .chs / .zh-CN / .简体 / -C). Unrelated files stay untouched.
    """
    sub_path = PurePosixPath(subtitle_name)
    if sub_path.suffix.lower() not in SUBTITLE_EXT:
        return False
    vstem = PurePosixPath(video_name).stem.casefold()
    sstem = sub_path.stem.casefold()
    if not vstem or not sstem:
        return False
    if sstem == vstem:
        return True
    for sep in (".", "-", "_", " "):
        prefix = vstem + sep
        if sstem.startswith(prefix):
            remainder = sstem[len(prefix):]
            tokens = [t for t in re.split(r"[-_.\s]+", remainder) if t]
            if tokens and all(_is_subtitle_tag_token(t) for t in tokens):
                return True
    return False


def build_new_subtitle_name(
    old_video_name: str,
    new_video_name: str,
    subtitle_name: str,
) -> Optional[str]:
    """Map subtitle filename from old video stem to new video stem, preserving suffix tags."""
    sub_path = PurePosixPath(subtitle_name)
    if sub_path.suffix.lower() not in SUBTITLE_EXT:
        return None
    old_stem = PurePosixPath(old_video_name).stem
    new_stem = PurePosixPath(new_video_name).stem
    sub_stem = sub_path.stem
    old_cf = old_stem.casefold()
    sub_cf = sub_stem.casefold()
    if not old_stem or not sub_stem:
        return None
    if sub_cf == old_cf:
        remainder = ""
    elif sub_cf.startswith(old_cf + ".") or sub_cf.startswith(old_cf + "-") or sub_cf.startswith(old_cf + "_") or sub_cf.startswith(old_cf + " "):
        remainder = sub_stem[len(old_stem):]
    else:
        return None
    return f"{new_stem}{remainder}{sub_path.suffix}"


def candidate_has_chinese_subtitle(candidate_name: str, related_subtitle_names: Iterable[str] = ()) -> bool:
    """Confirm Chinese subtitles for the candidate itself (never from the old filename)."""
    if CN_SUB_MARK_RE.search(PurePosixPath(candidate_name).stem):
        return True
    for sub_name in related_subtitle_names or []:
        if PurePosixPath(sub_name).suffix.lower() not in SUBTITLE_EXT:
            continue
        if CN_SUB_MARK_RE.search(PurePosixPath(sub_name).stem):
            return True
    return False


def build_subtitle_plan(
    video: dict,
    new_video_name: str,
    parent_subtitles: Iterable[dict],
    other_parent_videos: Iterable[dict] = (),
    rename_enabled: bool = True,
    existing_target_paths: Optional[Iterable[str]] = None,
) -> List[dict]:
    """Plan safe subtitle renames/keeps for one clear associated video.

    Every returned item records old_path/new_path/action/reason for persistence.
    """
    parent = normalize_cloud_path(video.get("orig_parent") or str(PurePosixPath(video["path"]).parent))
    old_video_name = video.get("name") or PurePosixPath(video["path"]).name
    existing = set(existing_target_paths or ())
    others = list(other_parent_videos or [])
    plans: List[dict] = []
    for sub in parent_subtitles:
        sub_name = sub.get("name") or PurePosixPath(sub["path"]).name
        sub_path = sub.get("path") or normalize_cloud_path(parent + "/" + sub_name)
        if not subtitle_matches_video(old_video_name, sub_name):
            continue
        # Never touch a subtitle that could belong to another video in the same folder.
        ambiguous = any(
            subtitle_matches_video(v.get("name") or PurePosixPath(v["path"]).name, sub_name)
            for v in others
        )
        if ambiguous:
            plans.append(
                {
                    "old_path": sub_path,
                    "new_path": "",
                    "action": "keep",
                    "reason": "字幕可关联同目录多个视频，保留原名待人工确认",
                }
            )
            continue
        new_sub_name = build_new_subtitle_name(old_video_name, new_video_name, sub_name)
        if not new_sub_name:
            continue
        new_sub_path = normalize_cloud_path(parent + "/" + new_sub_name)
        if not rename_enabled:
            plans.append(
                {
                    "old_path": sub_path,
                    "new_path": new_sub_path,
                    "action": "keep",
                    "reason": "未启用外挂字幕重命名，保留原名",
                }
            )
            continue
        if new_sub_path == sub_path:
            plans.append(
                {
                    "old_path": sub_path,
                    "new_path": new_sub_path,
                    "action": "keep",
                    "reason": "字幕名称已与新版匹配，无需移动",
                }
            )
            continue
        if new_sub_path in existing:
            plans.append(
                {
                    "old_path": sub_path,
                    "new_path": new_sub_path,
                    "action": "keep",
                    "reason": f"目标字幕文件名已存在（禁止覆盖）：{PurePosixPath(new_sub_path).name}",
                }
            )
            continue
        plans.append(
            {
                "old_path": sub_path,
                "new_path": new_sub_path,
                "action": "rename",
                "reason": "同名关联字幕，替换后按新版名称重命名（时间轴兼容性需下游刮削核验）",
            }
        )
    return plans


def summarize_subtitle_plan(plans: Iterable[dict]) -> Tuple[str, str]:
    """Return (status, detail) summarizing planned/executed subtitle actions."""
    items = list(plans or [])
    if not items:
        return "none", "无明确关联的外挂字幕"
    rename_n = sum(1 for p in items if p.get("action") == "rename")
    keep_n = len(items) - rename_n
    parts = []
    if rename_n:
        parts.append(f"拟重命名 {rename_n} 个外挂字幕")
    if keep_n:
        parts.append(f"保留原字幕 {keep_n} 个")
        reasons = [
            str(p.get("reason") or "").strip()
            for p in items
            if p.get("action") != "rename" and str(p.get("reason") or "").strip()
        ]
        if reasons:
            parts[-1] += f"（{reasons[0]}）"
    return ("planned" if rename_n else "kept"), "；".join(parts)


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
    "candidate_path", "candidate_size", "candidate_name", "expected_size",
    "backup_path", "new_path", "subtitle_plan", "subtitle_status", "subtitle_detail",
    "status", "step", "skip_reason", "detail",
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
                    expected_size INTEGER NOT NULL DEFAULT 0,
                    backup_path TEXT NOT NULL DEFAULT '',
                    new_path TEXT NOT NULL DEFAULT '',
                    subtitle_plan TEXT NOT NULL DEFAULT '[]',
                    subtitle_status TEXT NOT NULL DEFAULT '',
                    subtitle_detail TEXT NOT NULL DEFAULT '',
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
                    ("expected_size", "INTEGER NOT NULL DEFAULT 0"),
                    ("subtitle_plan", "TEXT NOT NULL DEFAULT '[]'"),
                    ("subtitle_status", "TEXT NOT NULL DEFAULT ''"),
                    ("subtitle_detail", "TEXT NOT NULL DEFAULT ''"),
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
                        candidate_name=?, backup_path=?, new_path=?, subtitle_plan=?,
                        subtitle_status=?, subtitle_detail=?, status=?, step=?,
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
                        item.get("subtitle_plan", "[]"),
                        item.get("subtitle_status", ""),
                        item.get("subtitle_detail", ""),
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
                     candidate_name, expected_size, backup_path, new_path, subtitle_plan,
                     subtitle_status, subtitle_detail, status, step, skip_reason,
                     detail, attempts, submitted_tid, created_at, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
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
                    int(item.get("expected_size", 0) or 0),
                    item.get("backup_path", ""),
                    item.get("new_path", ""),
                    item.get("subtitle_plan", "[]"),
                    item.get("subtitle_status", ""),
                    item.get("subtitle_detail", ""),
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

    def get_task_by_orig(self, target_root: str, orig_path: str) -> Optional[dict]:
        with self._lock, self._connect() as con:
            row = con.execute(
                "SELECT * FROM cu_tasks WHERE target_root=? AND orig_path=?",
                (target_root, orig_path),
            ).fetchone()
            return dict(row) if row else None

    def find_submitted_for_media(
        self, media_key: str, target_root: str, exclude_id: Optional[int] = None
    ) -> Optional[dict]:
        if not media_key:
            return None
        with self._lock, self._connect() as con:
            rows = con.execute(
                "SELECT * FROM cu_tasks WHERE media_key=? AND target_root=? "
                "AND submitted_tid > 0 ORDER BY id",
                (media_key.upper(), target_root),
            ).fetchall()
            for r in rows:
                if exclude_id is None or int(r["id"]) != int(exclude_id):
                    return dict(r)
            return None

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
        self.excluded_dirs = 0
        self.up_to_date = 0
        self.pending = 0
        self.ready = 0
        self.needs_review = 0
        self.skipped = 0
        self.duplicate_codes = 0
        self.candidates_found = 0
        self.submitted_downloads = 0
        self.subtitles_planned = 0
        self.errors = 0
        self.events: List[dict] = []

    def to_dict(self) -> dict:
        return {
            "total_files": self.total_files,
            "video_files": self.video_files,
            "non_video_files": self.non_video_files,
            "excluded_dirs": self.excluded_dirs,
            "up_to_date": self.up_to_date,
            "pending": self.pending,
            "ready": self.ready,
            "needs_review": self.needs_review,
            "skipped": self.skipped,
            "duplicate_codes": self.duplicate_codes,
            "candidates_found": self.candidates_found,
            "submitted_downloads": self.submitted_downloads,
            "subtitles_planned": self.subtitles_planned,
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
        exclude_dirs: Optional[Iterable[str]] = None,
        dav_root_prefix: str = "",
        cd2_root_prefix: str = "/115open",
        cd2_token_root: str = "",
        rename_subtitles: bool = True,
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
        self.rename_subtitles = bool(rename_subtitles)
        self.dav_root_prefix = self._normalize_prefix(dav_root_prefix)
        self.cd2_root_prefix = self._normalize_prefix(cd2_root_prefix)
        self.cd2_token_root = str(cd2_token_root or "").strip()
        self._log = logger_fn or (lambda msg: None)
        self._should_stop = should_stop_fn or (lambda: False)
        t_root = normalize_config_cloud_path(target_root, self.dav_root_prefix)
        tm_root = normalize_config_cloud_path(temp_root, self.dav_root_prefix)
        b_root = normalize_config_cloud_path(backup_root, self.dav_root_prefix)
        self.roots = validate_cloud_upgrade_roots(t_root, tm_root, b_root)
        self.target_root = self.roots["target"]
        self.temp_root = self.roots["temp"]
        self.backup_root = self.roots["backup"]
        self.exclude_roots = resolve_exclude_dirs(
            self.target_root, exclude_dirs or [], self.dav_root_prefix
        )
        self._scan_target_paths: set = set()
        self._scan_videos_by_parent: Dict[str, List[dict]] = {}
        self._scan_subs_by_parent: Dict[str, List[dict]] = {}
        self._scan_temp_subs_by_parent: Dict[str, List[dict]] = {}

    @staticmethod
    def _normalize_prefix(raw: str) -> str:
        text = str(raw or "").strip()
        if not text:
            return ""
        p = normalize_cloud_path(text)
        return "" if p == "/" else p

    def cd2_save_path(self, path: str) -> str:
        """CD2 native path (never doubles /115open)."""
        return internal_to_cd2_path(path, self.cd2_root_prefix)

    def avdb_save_path(self, path: str) -> str:
        """AVdb CloudDrive2 save_path, relative to the CD2 API token root when configured."""
        full = self.cd2_save_path(path)
        token = self.cd2_token_root
        if not token:
            return full
        token_norm = normalize_config_cloud_path(token, "")
        if token_norm == "/":
            return full
        if full != token_norm and not full.startswith(token_norm + "/"):
            raise CloudPathPolicyError(
                f"云端临时目录不在 CD2 API Token 根目录内：{full}（Token 根目录：{token_norm}）"
            )
        rel = full[len(token_norm):].lstrip("/")
        if not rel:
            raise CloudPathPolicyError("云端临时目录不能等于 CD2 API Token 根目录")
        return "/" + rel

    @staticmethod
    def _parse_tokens(raw) -> List[str]:
        if isinstance(raw, (list, tuple, set)):
            return [str(x).strip() for x in raw if str(x).strip()]
        return [t.strip() for t in str(raw or "").replace("，", ",").split(",") if t.strip()]

    def _pace(self) -> None:
        if self.request_interval > 0:
            time.sleep(self.request_interval)

    # -- WebDAV helpers --------------------------------------------------
    def _stat(self, path: str) -> Optional[dict]:
        try:
            return self.dav.stat(path)
        except Exception as exc:
            self._log(f"[CloudUpgrade] STAT_FAIL {path}: {exc}")
            raise

    def _walk_files(self, root: str, skip_roots: Iterable[str] = ()) -> Tuple[List[dict], int, int]:
        """List files recursively once per directory; skip excluded subtrees entirely."""
        skip = [normalize_cloud_path(s) for s in skip_roots if s]
        exclude = list(self.exclude_roots)
        files: List[dict] = []
        excluded_dirs = 0
        failures = 0
        consecutive_failures = 0
        stack: List[Tuple[str, int]] = [(normalize_cloud_path(root), 0)]
        visited = set()
        while stack:
            cur, depth = stack.pop()
            if cur in visited:
                continue
            visited.add(cur)
            if self._should_stop():
                break
            if depth > MAX_SCAN_DEPTH:
                continue
            self._pace()
            try:
                rows = self.dav.propfind(cur, depth="1")
                consecutive_failures = 0
            except Exception as exc:
                failures += 1
                consecutive_failures += 1
                self._log(f"[CloudUpgrade] LIST_FAIL {cur}: {exc}")
                msg = str(exc)
                if "HTTP 401" in msg or "HTTP 403" in msg:
                    self.store.set_paused(True)
                    self._log("[CloudUpgrade] WebDAV 认证/权限异常，已暂停云端洗版任务")
                    break
                if consecutive_failures >= self.breaker_threshold:
                    self.store.set_paused(True)
                    self._log("[CloudUpgrade] 连续读取失败达到熔断阈值，已暂停并停止本次目录遍历")
                    break
                continue
            norm_cur = cur.rstrip("/")
            for row in rows:
                try:
                    path = normalize_cloud_path(row.get("path") or "")
                except CloudPathPolicyError:
                    continue
                if path.rstrip("/") == norm_cur:
                    continue
                name = row.get("name") or PurePosixPath(path).name
                is_dir = bool(row.get("is_dir"))
                if is_dir:
                    if any(is_within(path, s) for s in skip):
                        continue
                    if any(is_within(path, s) for s in exclude):
                        excluded_dirs += 1
                        continue
                    if (
                        name in SKIP_NAMES
                        or name.startswith(".")
                        or name.casefold() in DEFAULT_EXCLUDE_DIR_NAMES
                    ):
                        excluded_dirs += 1
                        continue
                    if self.recursive:
                        stack.append((path, depth + 1))
                    continue
                if any(is_within(path, s) for s in skip):
                    continue
                if any(is_within(path, s) for s in exclude):
                    continue
                if name in SKIP_NAMES or name.startswith("."):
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
        return files, excluded_dirs, failures

    def _move_no_overwrite(self, src: str, dest: str, prechecked: bool = False) -> None:
        """Pre-check destination absence, then server-enforced Overwrite:F MOVE + verify."""
        if not prechecked:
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
        target_files, target_excluded, target_list_errors = self._walk_files(
            self.target_root, skip_roots=[self.temp_root, self.backup_root]
        )
        temp_files, _, temp_list_errors = self._walk_files(
            self.temp_root, skip_roots=[self.target_root, self.backup_root]
        )
        report.total_files = len(target_files) + len(temp_files)
        report.excluded_dirs = target_excluded
        report.errors += target_list_errors + temp_list_errors

        # Snapshot maps (target subtitles/videos by folder; temp subtitles for candidate C confirmation)
        videos_by_parent: Dict[str, List[dict]] = {}
        subs_by_parent: Dict[str, List[dict]] = {}
        target_videos: List[dict] = []
        self._scan_target_paths = {f["path"] for f in target_files}
        for f in target_files:
            ext = PurePosixPath(f["name"]).suffix.lower()
            parent_v = videos_by_parent.setdefault(f["parent"], [])
            if ext in VIDEO_EXT:
                target_videos.append(f)
                parent_v.append(f)
            else:
                report.non_video_files += 1
                if ext in SUBTITLE_EXT:
                    subs_by_parent.setdefault(f["parent"], []).append(f)
        temp_subs_by_parent: Dict[str, List[dict]] = {}
        for f in temp_files:
            if PurePosixPath(f["name"]).suffix.lower() in SUBTITLE_EXT:
                temp_subs_by_parent.setdefault(f["parent"], []).append(f)
        self._scan_videos_by_parent = videos_by_parent
        self._scan_subs_by_parent = subs_by_parent
        self._scan_temp_subs_by_parent = temp_subs_by_parent

        # Candidate index (temp -> code -> [file]); only complete target-version videos qualify
        candidates: Dict[str, List[dict]] = {}
        for f in temp_files:
            ext = PurePosixPath(f["name"]).suffix.lower()
            if ext not in VIDEO_EXT:
                continue
            if int(f.get("size") or 0) <= 0:
                continue
            if f["name"].lower().endswith(INCOMPLETE_SUFFIXES):
                continue
            parent_names = self._relative_parents(self.temp_root, f["path"])
            code, conflict = inspect_media_code(
                f["name"], parent_names, self.region, self.keep_tokens
            )
            if conflict or not code:
                continue
            if classify_cloud_version(f["name"], self.target_kw, self.old_crack_kw) != "target":
                continue
            if is_multipart_name(f["name"]):
                continue
            candidates.setdefault(code.upper(), []).append(f)
        report.candidates_found = sum(len(v) for v in candidates.values())

        # Pass 1: classify all video files in target
        records: List[dict] = []
        for f in target_videos:
            ext = PurePosixPath(f["name"]).suffix.lower()
            report.video_files += 1
            parent_names = self._relative_parents(self.target_root, f["path"])
            code, conflict = inspect_media_code(
                f["name"], parent_names, self.region, self.keep_tokens
            )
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
                "subtitle_plan": "[]",
                "subtitle_status": "",
                "subtitle_detail": "",
            }
            junk = is_junk_file(
                f["name"], ext, f["size"], code,
                region=self.region, small_ad_mb=self.small_ad_mb,
                extra_junk_keywords=self.extra_junk_keywords,
            )
            if conflict:
                rec["status"] = ST_SKIP
                rec["skip_reason"] = conflict
            elif junk:
                rec["status"] = ST_SKIP
                rec["skip_reason"] = "疑似广告或杂文件（不处理）"
            elif not code:
                rec["status"] = ST_SKIP
                rec["skip_reason"] = "无法解析媒体标识符"
            elif is_multipart_name(f["name"]):
                rec["status"] = ST_NEEDS_REVIEW
                rec["skip_reason"] = "多分段视频（PART/CD），需人工确认"
            records.append(rec)

        # Pass 2: group by code to detect multiple-file conflicts (global within target)
        by_code: Dict[str, List[dict]] = {}
        for rec in records:
            if rec["media_key"]:
                by_code.setdefault(rec["media_key"], []).append(rec)
        report.duplicate_codes = sum(1 for recs in by_code.values() if len(recs) > 1)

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
                        existing = self.store.get_task_by_orig(self.target_root, rec["orig_path"])
                        expected_size = int((existing or {}).get("expected_size") or 0)
                        cand_size = int(cand.get("size") or 0)
                        if expected_size > 0 and cand_size != expected_size:
                            rec["status"] = ST_PENDING
                            rec["skip_reason"] = (
                                f"候选文件尚未下载完整：实际 {cand_size} 字节与 AVdb 预期"
                                f" {expected_size} 字节不一致"
                            )
                            rec["detail"] = "等待临时目录中的候选文件完整落盘后再匹配，绝不使用未完成文件替换"
                        else:
                            try:
                                self._plan_candidate(rec, cand)
                                report.subtitles_planned += int(rec.pop("_subtitle_renames", 0))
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
        temp_parent = cand.get("parent") or str(PurePosixPath(cand["path"]).parent)
        temp_sibs = self._scan_temp_subs_by_parent.get(temp_parent, [])
        related_names = [
            s["name"] for s in temp_sibs if subtitle_matches_video(cand["name"], s["name"])
        ]
        has_cn_sub = candidate_has_chinese_subtitle(cand["name"], related_names)
        new_name = build_new_video_name(
            rec["media_key"], cand["name"], has_chinese_sub=has_cn_sub, fallback_name=rec["orig_name"]
        )
        dest = normalize_cloud_path(rec["orig_parent"] + "/" + new_name)
        if dest != rec["orig_path"]:
            exists = (
                dest in self._scan_target_paths
                if self._scan_target_paths
                else (self._stat(dest) is not None)
            )
            if exists:
                raise CloudUpgradeError(f"目标文件名冲突（禁止覆盖）：{PurePosixPath(dest).name}")
        backup = build_backup_path(rec["orig_path"], self.target_root, self.backup_root)
        if self._stat(backup) is not None:
            raise CloudUpgradeError(f"备份目录已存在同名文件：{backup}")
        video_ctx = {
            "path": rec["orig_path"],
            "name": rec["orig_name"],
            "orig_parent": rec["orig_parent"],
        }
        parent_videos = self._scan_videos_by_parent.get(rec["orig_parent"], [])
        other_videos = [v for v in parent_videos if v["path"] != rec["orig_path"]]
        plans = build_subtitle_plan(
            video_ctx,
            new_name,
            self._scan_subs_by_parent.get(rec["orig_parent"], []),
            other_parent_videos=other_videos,
            rename_enabled=self.rename_subtitles,
            existing_target_paths=self._scan_target_paths,
        )
        sub_status, sub_detail = summarize_subtitle_plan(plans)
        rec["candidate_path"] = cand["path"]
        rec["candidate_size"] = int(cand["size"] or 0)
        rec["candidate_name"] = cand["name"]
        rec["backup_path"] = backup
        rec["new_path"] = dest
        rec["subtitle_plan"] = json.dumps(plans, ensure_ascii=False)
        rec["subtitle_status"] = sub_status
        rec["subtitle_detail"] = sub_detail
        rec["_subtitle_renames"] = sum(1 for p in plans if p.get("action") == "rename")
        rec["status"] = ST_READY if self.require_manual_confirm else ST_CONFIRMED
        rec["skip_reason"] = ""
        cn_note = "（新版确认含中文字幕）" if has_cn_sub else "（未确认新版中文字幕，命名不带 -C）"
        rec["detail"] = (
            f"{'待人工确认' if self.require_manual_confirm else '已自动确认'}："
            f"旧文件将移入备份 {backup}，候选 {cand['name']} 将命名为 {new_name} 放入原父目录"
            f"{cn_note}；{sub_detail}"
        )

    def _submit_missing_candidates(self, report: CloudScanReport) -> int:
        submitted = 0
        pending_rows = self.store.list_tasks(statuses=(ST_PENDING,), limit=200)
        save_path = self.avdb_save_path(self.temp_root)
        for row in pending_rows:
            if self._should_stop():
                break
            code = row.get("media_key") or ""
            if not code or int(row.get("submitted_tid") or 0) > 0:
                continue
            # Never submit the same media key twice (even across different task rows)
            dup = self.store.find_submitted_for_media(code, self.target_root, exclude_id=int(row["id"]))
            if dup is not None:
                continue
            try:
                arts = self.avdb.search_ltx_by_number(code, ltx_keywords=self.target_kw)
                if not arts:
                    continue
                art = arts[0]
                tid = int(art["tid"])
                expected_size = int(art.get("size_bytes") or 0)
                self.avdb.submit_download(
                    tid=tid, downloader=self.downloader, save_path=save_path
                )
                submitted += 1
                self.store.update_task(
                    int(row["id"]),
                    submitted_tid=tid,
                    expected_size=expected_size,
                    detail=(
                        f"已向 AVdb 提交候选下载（tid={tid}）至 CD2 路径 {save_path}，"
                        "需等待文件真实落盘并核验大小后才会匹配"
                    ),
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
                    self._finish_verify_and_complete(row)
                    return "completed"
            if s_backup and not s_orig and s_cand:
                self.store.update_task(tid, status=ST_CONFIRMED, step="", detail="重启恢复：旧文件已备份，继续执行新版移动")
                self._resume_from_backup(row)
                return "recovered"
        else:
            if s_backup and not s_orig and s_new and not s_cand:
                if self._verify_sizes(row, s_new):
                    self._finish_verify_and_complete(row)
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

    def _finish_verify_and_complete(
        self, row: dict, subtitle_plans: Optional[List[dict]] = None
    ) -> None:
        tid = int(row["id"])
        orig = normalize_cloud_path(row["orig_path"])
        new = normalize_cloud_path(row["new_path"])
        backup = normalize_cloud_path(row["backup_path"])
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
        if subtitle_plans is None:
            try:
                subtitle_plans = self._preflight_subtitle_plan(row, persist=False)
            except Exception as exc:
                self._log(f"[CloudUpgrade] SUBTITLE_PLAN_ERR #{tid}: {exc}")
                subtitle_plans = []
        self.store.update_task(tid, step=STEP_SUBTITLES, detail="视频验收通过，正在处理外挂字幕")
        sub_status, sub_detail = self._apply_subtitle_plan(row, subtitle_plans)
        self.store.update_task(
            tid,
            status=ST_COMPLETED,
            step="done",
            detail=f"替换完成：新文件 {new}，旧文件已备份至 {backup}；{sub_detail}",
            skip_reason="",
        )
        self._log(f"[CloudUpgrade] SUBTITLES #{tid} {sub_status}: {sub_detail}")

    # -- Subtitle plan validation / execution -----------------------------
    def _parse_subtitle_plan(self, row: dict) -> List[dict]:
        raw = row.get("subtitle_plan")
        if raw in (None, ""):
            return []
        if isinstance(raw, list):
            data = raw
        else:
            try:
                data = json.loads(str(raw))
            except Exception as exc:
                raise CloudUpgradeError(f"字幕计划无法解析：{exc}") from exc
        if not isinstance(data, list):
            raise CloudUpgradeError("字幕计划格式无效")
        return [dict(x) for x in data if isinstance(x, dict)]

    def _validate_subtitle_item(self, row: dict, item: dict) -> Tuple[str, str]:
        """Validate subtitle plan paths strictly against the task's original parent."""
        orig_parent = PurePosixPath(normalize_cloud_path(row["orig_parent"])).as_posix()
        old_path = normalize_cloud_path(item.get("old_path") or "")
        new_name = str(item.get("new_path") or "")
        old_name = PurePosixPath(old_path).name
        if PurePosixPath(old_path).suffix.lower() not in SUBTITLE_EXT:
            raise CloudPathPolicyError(f"字幕文件扩展名不在允许范围：{old_path}")
        if not is_strict_descendant(old_path, self.target_root):
            raise CloudPathPolicyError(f"原字幕路径越界：{old_path}")
        if PurePosixPath(old_path).parent.as_posix() != orig_parent:
            raise CloudPathPolicyError(f"原字幕必须与原视频同目录：{old_path}")
        new_path = normalize_cloud_path(new_name) if new_name else ""
        if item.get("action") == "rename":
            if not new_path:
                raise CloudPathPolicyError("字幕重命名目标为空")
            if PurePosixPath(new_path).suffix.lower() not in SUBTITLE_EXT:
                raise CloudPathPolicyError(f"字幕目标扩展名无效：{new_path}")
            if not is_strict_descendant(new_path, self.target_root):
                raise CloudPathPolicyError(f"字幕目标路径越界：{new_path}")
            if PurePosixPath(new_path).parent.as_posix() != orig_parent:
                raise CloudPathPolicyError(f"字幕目标必须与原视频同目录：{new_path}")
            expected_name = build_new_subtitle_name(
                str(row.get("orig_name") or ""),
                PurePosixPath(str(row.get("new_path") or "")).name,
                old_name,
            )
            if not expected_name or PurePosixPath(new_path).name != expected_name:
                raise CloudPathPolicyError(
                    f"字幕目标不符合同名映射：{PurePosixPath(new_path).name}（期望 {expected_name}）"
                )
        return old_path, new_path

    def _preflight_subtitle_plan(self, row: dict, persist: bool = False) -> List[dict]:
        """Resolve planned subtitle renames safely before any video move."""
        plans = self._parse_subtitle_plan(row)
        if not plans:
            if persist:
                self.store.update_task(
                    int(row["id"]), subtitle_status="none",
                    subtitle_detail="无明确关联的外挂字幕",
                )
            else:
                row["subtitle_status"] = "none"
                row["subtitle_detail"] = "无明确关联的外挂字幕"
            return []
        effective: List[dict] = []
        changed = False
        for item in plans:
            old_path, new_path = self._validate_subtitle_item(row, item)
            action = str(item.get("action") or "keep")
            reason = str(item.get("reason") or "")
            entry = dict(item)
            entry["old_path"] = old_path
            if new_path:
                entry["new_path"] = new_path
            if action == "rename":
                s_old = self._stat(old_path)
                s_new = self._stat(new_path) if new_path else None
                if s_old is not None and not s_old.get("is_dir"):
                    if s_new is not None:
                        entry["action"] = "keep"
                        entry["reason"] = (
                            f"目标字幕文件名已存在（禁止覆盖）：{PurePosixPath(new_path).name}"
                        )
                        changed = True
                elif s_new is not None and not s_new.get("is_dir"):
                    # Already renamed before a crash: keep rename action for idempotent reconciliation.
                    pass
                else:
                    entry["action"] = "keep"
                    entry["reason"] = "原外挂字幕已不存在，保留其余文件"
                    changed = True
            effective.append(entry)
        status, detail = summarize_subtitle_plan(effective)
        if persist and changed:
            self.store.update_task(
                int(row["id"]),
                subtitle_plan=json.dumps(effective, ensure_ascii=False),
                subtitle_status=status,
                subtitle_detail=detail,
            )
        elif changed:
            row["subtitle_plan"] = json.dumps(effective, ensure_ascii=False)
        return effective

    def _apply_subtitle_plan(self, row: dict, plans: List[dict]) -> Tuple[str, str]:
        """Rename clearly-associated subtitles after video swap; revert partial moves on error."""
        tid = int(row["id"])
        if not plans:
            self.store.update_task(
                tid, subtitle_plan="[]", subtitle_status="none",
                subtitle_detail="无明确关联的外挂字幕",
            )
            return "none", "无明确关联的外挂字幕"
        results: List[dict] = []
        moved: List[Tuple[str, str]] = []
        kept_notes: List[str] = []
        renamed = 0
        had_error = False
        for item in plans:
            entry = dict(item)
            action = str(entry.get("action") or "keep")
            old_path = entry.get("old_path") or ""
            new_path = entry.get("new_path") or ""
            if action != "rename":
                kept_notes.append(str(entry.get("reason") or "保留原字幕"))
                entry["result"] = "kept"
                results.append(entry)
                continue
            try:
                old_path, new_path = self._validate_subtitle_item(row, entry)
            except Exception as exc:
                had_error = True
                entry["result"] = "kept"
                entry["reason"] = f"字幕路径校验失败，保留原字幕：{exc}"
                kept_notes.append(entry["reason"])
                results.append(entry)
                continue
            try:
                s_old = self._stat(old_path) if old_path else None
                s_new = self._stat(new_path) if new_path else None
                if s_old is not None and not s_old.get("is_dir") and s_new is None:
                    self._move_no_overwrite(old_path, new_path)
                    moved.append((old_path, new_path))
                    renamed += 1
                    entry["result"] = "renamed"
                elif s_old is None and s_new is not None and not s_new.get("is_dir"):
                    # Idempotent recovery: already renamed before crash
                    renamed += 1
                    entry["result"] = "renamed"
                elif s_old is None and s_new is None:
                    entry["result"] = "kept"
                    entry["reason"] = "原字幕与目标字幕均不存在"
                    kept_notes.append(entry["reason"])
                else:
                    entry["result"] = "kept"
                    entry["reason"] = "目标字幕已存在，禁止覆盖，保留现状"
                    kept_notes.append(entry["reason"])
            except Exception as exc:
                had_error = True
                entry["result"] = "kept"
                entry["reason"] = f"字幕重命名失败，已保留原字幕：{exc}"
                kept_notes.append(entry["reason"])
                # Revert any subtitles already renamed in this batch (including a
                # move that succeeded before post-move verification failed).
                if new_path and (old_path, new_path) not in moved:
                    moved.append((old_path, new_path))
                for old_m, new_m in reversed(moved):
                    try:
                        if self._stat(new_m) is not None and self._stat(old_m) is None:
                            self._move_no_overwrite(new_m, old_m)
                    except Exception as revert_exc:
                        entry["reason"] += f"；字幕还原失败 {old_m}：{revert_exc}"
                        had_error = True
                renamed = 0
                results.append(entry)
                break
            results.append(entry)
            if had_error:
                break

        items = results
        if renamed and not kept_notes and not had_error:
            status = "renamed"
            detail = f"已重命名外挂字幕 {renamed} 个"
        elif renamed:
            status = "partial"
            detail = (
                f"已重命名外挂字幕 {renamed} 个；保留原字幕 {len(kept_notes)} 个"
                + (f"（{kept_notes[0]}）" if kept_notes else "")
            )
        elif had_error:
            status = "failed"
            detail = "字幕重命名失败，已保留原字幕：" + "；".join(kept_notes[:3])
        else:
            status = "kept"
            detail = "外挂字幕保留原名：" + ("；".join(kept_notes[:3]) or "无需要重命名的字幕")
        self.store.update_task(
            tid,
            subtitle_plan=json.dumps(items, ensure_ascii=False),
            subtitle_status=status,
            subtitle_detail=detail,
        )
        return status, detail

    def _restore_subtitles(self, row: dict) -> str:
        """Best-effort restore renamed subtitles back to old names when restoring backup."""
        try:
            plans = self._parse_subtitle_plan(row)
        except Exception as exc:
            return f"字幕还原跳过：{exc}"
        if not plans:
            return "无字幕需要还原"
        restored = 0
        notes: List[str] = []
        updated: List[dict] = []
        for item in plans:
            entry = dict(item)
            action = str(entry.get("action") or "")
            result = str(entry.get("result") or "")
            if action != "rename" and result != "renamed":
                updated.append(entry)
                continue
            try:
                old_path, new_path = self._validate_subtitle_item(row, entry)
            except Exception as exc:
                notes.append(f"字幕路径校验失败：{exc}")
                updated.append(entry)
                continue
            if not new_path or old_path == new_path:
                updated.append(entry)
                continue
            try:
                s_old = self._stat(old_path)
                s_new = self._stat(new_path)
                if s_new is not None and s_old is None:
                    self._move_no_overwrite(new_path, old_path)
                    restored += 1
                    entry["result"] = "restored"
                elif s_old is not None:
                    entry["result"] = "restored"
                else:
                    notes.append(f"字幕目标不存在，无法还原：{new_path}")
            except Exception as exc:
                notes.append(f"字幕还原失败：{exc}")
            updated.append(entry)
        detail = f"已还原字幕 {restored} 个" if restored else "字幕还原：无需移动"
        if notes:
            detail += "；" + "；".join(notes[:3])
        try:
            self.store.update_task(
                int(row["id"]),
                subtitle_plan=json.dumps(updated, ensure_ascii=False),
                subtitle_status="restored" if restored or not notes else "restore_partial",
                subtitle_detail=detail,
            )
        except Exception:
            pass
        return detail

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

        # Preflight subtitle plan (read-only until execution; detects conflicts/missing files early)
        sub_plans = self._preflight_subtitle_plan(row, persist=False)
        sub_plan_json = json.dumps(sub_plans, ensure_ascii=False)
        sub_rename_n = sum(1 for p in sub_plans if p.get("action") == "rename")
        sub_keep_n = len(sub_plans) - sub_rename_n

        if self.dry_run:
            sub_part = (
                f"；④ 字幕：拟重命名 {sub_rename_n} 个，保留 {sub_keep_n} 个"
                if sub_plans else "；④ 无外挂字幕需处理"
            )
            plan = (
                f"演练模式（未执行）：① MOVE {orig} → {backup}；② MOVE {cand} → {new}；"
                f"③ 核验新文件存在且大小一致，旧文件留备份{sub_part}"
            )
            self.store.update_task(
                tid, detail=plan, step="planned", subtitle_plan=sub_plan_json
            )
            self._log(f"[CloudUpgrade] DRY_PLAN #{tid} {plan}")
            return "dry"

        # Step 1: move old file to backup
        self.store.update_task(
            tid, status=ST_EXECUTING, step=STEP_MOVE_OLD, attempts=int(row.get("attempts") or 0) + 1,
            backup_path=backup, new_path=new, subtitle_plan=sub_plan_json,
            detail=f"开始替换：正在将旧文件移入备份 {backup}",
        )
        try:
            self._move_no_overwrite(orig, backup, prechecked=True)
            self.store.update_task(tid, step=STEP_MOVE_NEW, detail="旧文件已移入备份，正在移入新文件")
            if self._stat(new) is not None:
                raise CloudUpgradeError(f"目标位置已存在文件：{new}")
            self._move_no_overwrite(cand, new, prechecked=True)
            self.store.update_task(tid, step=STEP_VERIFY, detail="新文件已移入，正在验收")
            self._finish_verify_and_complete(
                {**row, "new_path": new, "backup_path": backup},
                subtitle_plans=sub_plans,
            )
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
            sub_detail = self._restore_subtitles(row)
            self.store.update_task(
                tid, status=ST_RESTORED, step="",
                detail=f"已从备份恢复旧文件至原位置 {orig}（新版已退回临时目录）；{sub_detail}",
            )
            return {"ok": True, "detail": f"已恢复：{backup} → {orig}；{sub_detail}"}
        except Exception as exc:
            return {"ok": False, "detail": f"恢复失败：{exc}"}
