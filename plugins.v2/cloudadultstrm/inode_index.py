"""Universal SQLite Inode index linking library .strm files to inbox .strm & 115 cloud paths.

Scraper-agnostic: works with NGi, MDC-NG, MetaTube, or manual hardlink libraries.
"""
from __future__ import annotations

import os
import re
import sqlite3
import threading
import time
import urllib.parse
from pathlib import Path, PurePosixPath
from typing import Dict, List, Optional, Tuple

from .models import ZoneRule

# Extracts '/media/...' from OneStrm URLs like:
#   http://192.168.1.100:18003/?pickcode=abc&sha1=DEF/media/adult/inbox/JP/ABC-123-LTX.mp4
ONESTRM_MEDIA_PATH_RE = re.compile(r"sha1=[A-Fa-f0-9]+(/.*)$")


def derive_cloud_media_root(cloud_inbox: str) -> str:
    """Derive the shared 115 media root containing both inbox and legacy library zones.

    Example:
        '/115open/media/adult/inbox/JP' -> '/115open/media/adult'
    Refuses to walk above depth 3 (e.g. never returns '/' or '/115open' or '/115open/media').
    """
    norm = "/" + (cloud_inbox or "").strip("/")
    parts = [p for p in PurePosixPath(norm).parts if p != "/"]
    if len(parts) >= 5:
        return "/" + "/".join(parts[:-2])
    if len(parts) == 4:
        return "/" + "/".join(parts[:-1])
    return norm


def parse_cloud_path_from_strm(
    strm_content: str,
    cloud_inbox: str,
    allowed_root: Optional[str] = None,
) -> Optional[str]:
    """Resolve the exact WebDAV cloud file path from a .strm file's first line.

    Supports:
    - OneStrm format: http://host:port/?pickcode=...&sha1=.../media/adult/inbox/JP/file.mp4
    - Standard URL path format: http://host:port/d/115open/media/adult/inbox/JP/file.mp4
    - Direct POSIX path format: /115open/media/adult/inbox/JP/file.mp4
    Always verifies the resolved path lives strictly inside allowed_root (defaults to cloud_inbox)!
    """
    line = (strm_content or "").strip().splitlines()[0].strip() if (strm_content or "").strip() else ""
    if not line:
        return None
    cloud_inbox_norm = "/" + cloud_inbox.strip("/")
    allowed_norm = "/" + (allowed_root or cloud_inbox).strip("/")

    # Derive optional mount root prefix (e.g. '/115open') before '/media/...'
    mount_prefix = ""
    if "/media/" in cloud_inbox_norm:
        mount_prefix = cloud_inbox_norm.split("/media/", 1)[0]

    candidate: Optional[str] = None
    m = ONESTRM_MEDIA_PATH_RE.search(line)
    if m:
        rel = urllib.parse.unquote(m.group(1))
        candidate = (mount_prefix + rel) if mount_prefix and not rel.startswith(mount_prefix + "/") else rel
    elif line.startswith(("http://", "https://")):
        parsed = urllib.parse.urlparse(line)
        url_path = urllib.parse.unquote(parsed.path)
        for prefix in (cloud_inbox_norm, allowed_norm):
            idx = url_path.find(prefix + "/")
            if idx != -1:
                candidate = url_path[idx:]
                break
        if not candidate and mount_prefix and "/media/" in url_path:
            rel = url_path[url_path.find("/media/"):]
            candidate = mount_prefix + rel
    elif line.startswith("/"):
        candidate = urllib.parse.unquote(line)

    if not candidate:
        return None
    candidate = "/" + candidate.lstrip("/")
    if not candidate.startswith(allowed_norm + "/"):
        return None
    # Prevent path traversal
    if ".." in PurePosixPath(candidate).parts:
        return None
    return candidate


class InodeIndex:
    """Persistent SQLite index mapping library .strm paths to inbox .strm & cloud paths."""

    def __init__(self, db_path: Path) -> None:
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
                CREATE TABLE IF NOT EXISTS strm_links (
                    library_path TEXT PRIMARY KEY,
                    inbox_path TEXT NOT NULL,
                    cloud_path TEXT,
                    zone_name TEXT NOT NULL,
                    dev INTEGER NOT NULL,
                    ino INTEGER NOT NULL,
                    updated_at REAL NOT NULL
                )
                """
            )
            con.execute("CREATE INDEX IF NOT EXISTS idx_strm_inode ON strm_links(dev, ino)")
            con.execute("CREATE INDEX IF NOT EXISTS idx_strm_inbox ON strm_links(inbox_path)")
            con.commit()

    def rebuild(self, rules: List[ZoneRule]) -> Dict[str, dict]:
        """Scan configured local_inbox and local_library dirs and refresh the inode mapping."""
        now = time.time()
        rows_to_insert: List[Tuple] = []
        summary: Dict[str, dict] = {}

        for rule in rules:
            in_root = Path(rule.local_inbox)
            lib_root = Path(rule.local_library)
            inbox_by_inode: Dict[Tuple[int, int], Tuple[str, Optional[str]]] = {}

            if in_root.is_dir():
                for p in sorted(in_root.rglob("*.strm")):
                    if not p.is_file():
                        continue
                    try:
                        st = p.stat()
                        content = p.read_text(encoding="utf-8", errors="ignore")
                    except OSError:
                        continue
                    cloud_path = parse_cloud_path_from_strm(content, rule.cloud_inbox)
                    inbox_by_inode[(st.st_dev, st.st_ino)] = (str(p), cloud_path)

            linked_count = 0
            if lib_root.is_dir():
                for p in sorted(lib_root.rglob("*.strm")):
                    if ".ngi-wash-recycle" in p.parts or "behind the scenes" in p.parts:
                        continue
                    if not p.is_file():
                        continue
                    try:
                        st = p.stat()
                    except OSError:
                        continue
                    hit = inbox_by_inode.get((st.st_dev, st.st_ino))
                    if hit:
                        inbox_path, cloud_path = hit
                        rows_to_insert.append(
                            (str(p), inbox_path, cloud_path, rule.name, st.st_dev, st.st_ino, now)
                        )
                        linked_count += 1

            summary[rule.name] = {
                "inbox_strms": len(inbox_by_inode),
                "indexed_links": linked_count,
            }

        with self._lock, self._connect() as con:
            con.execute("DELETE FROM strm_links")
            con.executemany(
                """
                INSERT OR REPLACE INTO strm_links
                    (library_path, inbox_path, cloud_path, zone_name, dev, ino, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                rows_to_insert,
            )
            con.commit()
        return summary

    def lookup_by_library_path(self, library_path: str) -> Optional[dict]:
        with self._lock, self._connect() as con:
            row = con.execute(
                "SELECT * FROM strm_links WHERE library_path = ?",
                (library_path,),
            ).fetchone()
            return dict(row) if row else None

    def remove_by_library_path(self, library_path: str) -> None:
        with self._lock, self._connect() as con:
            con.execute("DELETE FROM strm_links WHERE library_path = ?", (library_path,))
            con.commit()

    def count_links(self) -> int:
        with self._lock, self._connect() as con:
            row = con.execute("SELECT count(*) FROM strm_links").fetchone()
            return int(row[0]) if row else 0

    def list_links(self) -> List[dict]:
        with self._lock, self._connect() as con:
            rows = con.execute(
                "SELECT library_path, cloud_path, zone_name FROM strm_links"
            ).fetchall()
            return [dict(r) for r in rows]
