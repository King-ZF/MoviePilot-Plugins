"""Module 1: Cloud staging -> clean flat STRM inbox organizer (WebDAV, zero FUSE)."""
from __future__ import annotations

from datetime import datetime
from pathlib import PurePosixPath
from typing import Callable, Iterable, List, Optional

from .models import OrganizeStats, ZoneRule
from .sanitizer import (
    SIDECAR_DIR_NAMES,
    SKIP_NAMES,
    VIDEO_EXT,
    clean_code_filename,
    clean_en_filename,
    clean_free_cn_filename,
    is_junk_file,
    parent_is_code_folder,
    parse_code,
)
from .webdav import WebDAVClient

MAX_DEPTH = 8
PROTECTED_DIR_NAMES = {"quarantine", "@eadir", "#recycle", "$recycle.bin"}


class CloudOrganizer:
    """Scans cloud_staging directories, removes explicit junk files, and moves clean videos to cloud_inbox."""

    def __init__(
        self,
        dav: WebDAVClient,
        small_ad_mb: int = 40,
        extra_keep_tokens: Optional[Iterable[str]] = None,
        extra_junk_keywords: Optional[Iterable[str]] = None,
        ltx_codes: Optional[Iterable[str]] = None,
        ltx_keywords: Optional[Iterable[str]] = None,
        logger_fn: Optional[Callable[[str], None]] = None,
    ) -> None:
        self.dav = dav
        self.small_ad_mb = small_ad_mb
        self.extra_keep_tokens = list(extra_keep_tokens or [])
        self.extra_junk_keywords = list(extra_junk_keywords or [])
        self.ltx_codes = {str(c).strip().upper() for c in (ltx_codes or []) if str(c).strip()}
        self.ltx_keywords = [str(k).strip().upper() for k in (ltx_keywords or ["LTX"]) if str(k).strip()] or ["LTX"]
        self._log = logger_fn or (lambda msg: None)

    def _should_force_ltx(self, code: str, name: str, parents: List[str], region: str) -> bool:
        """Detect LTX provenance via parent folder/filename keywords, upgrade queue, or AVdb LTX log."""
        if region not in ("JP", "GENERIC"):
            return False
        if code.upper() in self.ltx_codes:
            return True
        hay = " ".join([name] + list(parents)).upper()
        return any(kw in hay for kw in self.ltx_keywords)

    def _walk(self, path: str, depth: int = 0):
        if depth > MAX_DEPTH:
            return
        try:
            rows = self.dav.propfind(path, depth="1")
        except Exception as exc:
            self._log(f"[Organizer] LIST_FAIL {path}: {exc}")
            return
        norm_root = path.rstrip("/")
        for row in rows:
            if row["path"].rstrip("/") == norm_root:
                continue
            name = row["name"]
            if name in SKIP_NAMES or name.startswith("."):
                continue
            if row["is_dir"]:
                if name.lower() in SIDECAR_DIR_NAMES:
                    continue
                yield from self._walk(row["path"], depth + 1)
            else:
                yield row

    @staticmethod
    def _relative_parents(root: str, file_path: str) -> List[str]:
        prefix = root.rstrip("/") + "/"
        if not file_path.startswith(prefix):
            return []
        parts = file_path[len(prefix):].split("/")
        return parts[:-1]

    def _record_event(self, stats: OrganizeStats, action: str, zone: str, src: str, dest: str = "", detail: str = "") -> None:
        stats.events.append(
            {
                "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "action": action,
                "zone": zone,
                "src": src,
                "dest": dest,
                "detail": detail,
            }
        )

    def _collect_subdirs(self, path: str, depth: int = 0) -> List[tuple]:
        """Collect subdirectories inside staging root as (depth, path) tuples."""
        if depth >= MAX_DEPTH:
            return []
        try:
            rows = self.dav.propfind(path, depth="1")
        except Exception as exc:
            self._log(f"[Organizer] LIST_FAIL {path}: {exc}")
            return []
        norm_root = path.rstrip("/")
        dirs: List[tuple] = []
        for row in rows:
            if row["path"].rstrip("/") == norm_root:
                continue
            if not row.get("is_dir"):
                continue
            name = row["name"]
            if (
                name in SKIP_NAMES
                or name.startswith(".")
                or name.lower() in SIDECAR_DIR_NAMES
                or name.lower() in PROTECTED_DIR_NAMES
            ):
                continue
            dirs.append((depth + 1, row["path"].rstrip("/")))
            dirs.extend(self._collect_subdirs(row["path"], depth + 1))
        return dirs

    def _cleanup_empty_dirs(self, rule: ZoneRule, dry_run: bool, stats: OrganizeStats) -> None:
        """Bottom-up removal of verified-empty subdirectories inside rule.cloud_staging only."""
        subdirs = self._collect_subdirs(rule.cloud_staging, depth=0)
        # Deepest first so nested empty folders collapse cleanly bottom-up
        subdirs.sort(key=lambda item: (-item[0], item[1]))
        for _, dir_path in subdirs:
            try:
                removed = self.dav.delete_empty_dir(
                    dir_path,
                    allowed_root=rule.cloud_staging,
                    dry_run=dry_run,
                )
                if removed:
                    stats.cleaned_dirs += 1
                    act = "DRY_DEL_EMPTY_DIR" if dry_run else "DEL_EMPTY_DIR"
                    self._log(f"[Organizer] {act} {dir_path}")
                    self._record_event(stats, act, rule.name, dir_path)
            except Exception as exc:
                stats.errors += 1
                self._log(f"[Organizer] ERR_EMPTY_DIR {dir_path}: {exc}")
                self._record_event(stats, "ERROR", rule.name, dir_path, detail=str(exc))

    def run_zone(self, rule: ZoneRule, dry_run: bool = True, stats: Optional[OrganizeStats] = None) -> OrganizeStats:
        stats = stats or OrganizeStats()
        if not rule.cloud_staging or not rule.cloud_inbox:
            return stats
        if not self.dav.exists(rule.cloud_staging):
            self._log(f"[Organizer] Staging dir not found, skipping: {rule.cloud_staging}")
            return stats

        rows = list(self._walk(rule.cloud_staging))
        # Process largest videos first so real multi-GB features claim target slots before smaller clips
        rows.sort(key=lambda r: (-(int(r.get("size") or 0)), str(r.get("path") or "")))
        for row in rows:
            try:
                self._process_file(rule, row, dry_run, stats)
            except Exception as exc:
                stats.errors += 1
                self._log(f"[Organizer] ERR {row['path']}: {exc}")
                self._record_event(stats, "ERROR", rule.name, row["path"], detail=str(exc))

        self._cleanup_empty_dirs(rule, dry_run=dry_run, stats=stats)
        return stats

    def _process_file(self, rule: ZoneRule, row: dict, dry_run: bool, stats: OrganizeStats) -> None:
        src = row["path"]
        name = row["name"]
        ext = PurePosixPath(name).suffix.lower()
        parents = self._relative_parents(rule.cloud_staging, src)

        parsed_from_name = parse_code(name, rule.region)

        # Evaluate junk/small-ad rules using the file's OWN parsed code so a tiny ad
        # sitting inside a code-named folder cannot borrow the folder's code to bypass <40MB filtering.
        if is_junk_file(
            name,
            ext,
            row.get("size", 0),
            parsed_from_name,
            region=rule.region,
            small_ad_mb=self.small_ad_mb,
            extra_junk_keywords=self.extra_junk_keywords,
        ):
            self.dav.delete_file(src, dry_run=dry_run)
            stats.deleted += 1
            act = "DRY_DEL_JUNK" if dry_run else "DEL_JUNK"
            self._log(f"[Organizer] {act} {src}")
            self._record_event(stats, act, rule.name, src)
            return

        if ext not in VIDEO_EXT:
            stats.skipped += 1
            return

        parsed = parsed_from_name
        if not parsed:
            for parent_name in reversed(parents):
                parsed = parent_is_code_folder(parent_name, rule.region, self.extra_keep_tokens)
                if parsed:
                    break

        target_name: Optional[str] = None
        if parsed:
            force_ltx = self._should_force_ltx(parsed, name, parents, rule.region)
            target_name = clean_code_filename(name, parsed, self.extra_keep_tokens, force_ltx=force_ltx)
        elif rule.region == "EN":
            target_name = clean_en_filename(name)
            if not target_name:
                stats.quarantined += 1
                self._log(f"[Organizer] QUARANTINE_EN {src}")
                self._record_event(stats, "QUARANTINE", rule.name, src, detail="EN filename lacks valid English title")
                return
        elif rule.region in ("CN", "GENERIC"):
            target_name = clean_free_cn_filename(name)
            if not target_name:
                stats.quarantined += 1
                self._log(f"[Organizer] QUARANTINE_{rule.region} {src}")
                self._record_event(stats, "QUARANTINE", rule.name, src, detail="Filename empty after sanitization")
                return
        else:
            stats.unparsed += 1
            self._log(f"[Organizer] UNPARSED {src}")
            self._record_event(stats, "UNPARSED", rule.name, src, detail="No recognized JP code")
            return

        dest = f"{rule.cloud_inbox.rstrip('/')}/{target_name}"
        if src == dest:
            return
        if self.dav.exists(dest):
            stats.exists += 1
            self._log(f"[Organizer] SKIP_EXISTS {src} -> {dest}")
            self._record_event(stats, "SKIP_EXISTS", rule.name, src, dest)
            return

        self.dav.move_file(src, dest, dry_run=dry_run)
        stats.moved += 1
        act = "DRY_MOVE" if dry_run else "MOVE_OK"
        self._log(f"[Organizer] {act} {src} -> {dest}")
        self._record_event(stats, act, rule.name, src, dest)
