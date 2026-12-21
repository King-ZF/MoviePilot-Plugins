"""Module 2: Emby/Jellyfin library.deleted -> safe 115 cloud & inbox STRM deletion.

4 ironclad safety guards:
1. Whitelist: Only processes paths inside configured ZoneRule.local_library / media_server_prefix.
2. Circuit Breaker: Trips if > max_deletes_per_window events arrive within window_seconds.
3. Cooldown & Wash Guard: Waits cooldown_seconds, verifies target is truly gone, no sibling
   .strm replaced it, and no recent .ngi-wash-recycle activity for the same code.
4. Hardlink Uniqueness & Containment: Verifies inbox .strm has st_nlink == 1 and cloud_path
   lives strictly inside rule.cloud_inbox before single-file WebDAV DELETE (never deletes dirs).
"""
from __future__ import annotations

import collections
import os
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Callable, Deque, Dict, List, Optional, Tuple

from .inode_index import InodeIndex, parse_cloud_path_from_strm
from .models import ZoneRule
from .sanitizer import parse_code
from .webdav import WebDAVClient

NOTIFY_DIVIDER = "━━━━━━━━━━━━━━"


class SafeCloudDeleter:
    """Safely coordinates Emby/Jellyfin delete events with 115 cloud & inbox cleanup."""

    def __init__(
        self,
        rules: List[ZoneRule],
        index: InodeIndex,
        dav: Optional[WebDAVClient],
        dry_run: bool = True,
        cooldown_seconds: int = 15,
        wash_guard_seconds: int = 300,
        breaker_window_seconds: int = 60,
        breaker_max_events: int = 5,
        logger_fn: Optional[Callable[[str], None]] = None,
        audit_fn: Optional[Callable[[dict], None]] = None,
        notify_fn: Optional[Callable[[str, str], None]] = None,
        on_wash_detected: Optional[Callable[[ZoneRule, Path, List[Path]], bool]] = None,
        is_active_wash_fn: Optional[Callable[[ZoneRule, Path], bool]] = None,
    ) -> None:
        self.rules = rules
        self.index = index
        self.dav = dav
        self.dry_run = dry_run
        self.cooldown_seconds = max(0, int(cooldown_seconds))
        self.wash_guard_seconds = max(0, int(wash_guard_seconds))
        self.breaker_window_seconds = max(5, int(breaker_window_seconds))
        self.breaker_max_events = max(1, int(breaker_max_events))
        self._log = logger_fn or (lambda msg: None)
        self._audit = audit_fn or (lambda rec: None)
        self._notify = notify_fn or (lambda title, text: None)
        self._on_wash_detected = on_wash_detected
        self._is_active_wash_fn = is_active_wash_fn
        self._event_times: Deque[float] = collections.deque()
        self._breaker_open_until: float = 0.0
        self._last_breaker_notify_at: float = 0.0
        self._lock = threading.Lock()
        self._in_flight: set = set()

    def _emit_notify(
        self,
        title: str,
        text: str,
        blocks: Optional[List[Tuple[Optional[str], Optional[str]]]] = None,
    ) -> None:
        if blocks is not None:
            try:
                self._notify(title, text, blocks=blocks)
                return
            except TypeError:
                pass
        self._notify(title, text)

    def _find_cross_folder_wash_strms(self, rule: ZoneRule, lib_p: Path) -> List[Path]:
        """Find sibling .strm files of the same movie code in another directory under the same brand dir.

        Handles scraper actor-name translations (e.g. 'JUR-205 めぐり...' -> 'JUR-205 藤浦惠...')
        where the new LTX .strm lands in a newly named sibling folder and the old folder becomes empty.
        """
        code = parse_code(lib_p.name, rule.region) or parse_code(lib_p.parent.name, rule.region)
        if not code:
            return []
        brand_dir = lib_p.parent.parent
        try:
            lib_root = Path(rule.local_library).resolve()
            brand_resolved = brand_dir.resolve()
            inside_lib = brand_dir.is_dir() and (
                brand_resolved == lib_root or lib_root in brand_resolved.parents
            )
        except OSError:
            inside_lib = False
        if not inside_lib:
            return []

        code_upper = code.upper()
        code_lower = code.lower()
        found: List[Path] = []
        try:
            subdirs = sorted(brand_dir.iterdir())
        except OSError:
            return []
        for d in subdirs:
            if not d.is_dir() or d == lib_p.parent or d.name == ".ngi-wash-recycle":
                continue
            if code_lower not in d.name.lower():
                continue
            try:
                for p in sorted(d.glob("*.strm")):
                    if not p.is_file():
                        continue
                    p_code = parse_code(p.name, rule.region) or parse_code(d.name, rule.region) or ""
                    if p_code.upper() == code_upper:
                        found.append(p)
            except OSError:
                continue
        return found

    def _match_zone(self, item_path: str) -> Optional[tuple]:
        for rule in self.rules:
            local_path = rule.map_media_server_path(item_path)
            if local_path:
                return rule, local_path
        return None

    def _check_circuit_breaker(self) -> bool:
        """Returns True if allowed, False if circuit breaker tripped or currently open."""
        now = time.time()
        with self._lock:
            cutoff = now - self.breaker_window_seconds
            while self._event_times and self._event_times[0] < cutoff:
                self._event_times.popleft()
            if now < self._breaker_open_until:
                self._breaker_open_until = now + self.breaker_window_seconds
                return False
            if len(self._event_times) >= self.breaker_max_events:
                self._breaker_open_until = now + self.breaker_window_seconds
                return False
            self._event_times.append(now)
            return True

    def _should_notify_breaker(self) -> bool:
        """Deduplicate breaker alert notifications to at most once per breaker window."""
        now = time.time()
        with self._lock:
            if now - self._last_breaker_notify_at >= self.breaker_window_seconds:
                self._last_breaker_notify_at = now
                return True
            return False

    def _has_recent_wash_activity(self, rule: ZoneRule, lib_path: Path) -> bool:
        if self.wash_guard_seconds <= 0:
            return False
        recycle = Path(rule.local_library) / ".ngi-wash-recycle"
        if not recycle.is_dir():
            return False
        code = parse_code(lib_path.name, rule.region) or parse_code(lib_path.parent.name, rule.region)
        now = time.time()
        try:
            for entry in recycle.iterdir():
                try:
                    mtime = entry.stat().st_mtime
                except OSError:
                    continue
                if now - mtime > self.wash_guard_seconds:
                    continue
                if not code:
                    return True
                # Check if any file/dir inside this recent wash batch matches code
                for sub in entry.rglob("*"):
                    if code.lower() in sub.name.lower():
                        return True
        except OSError:
            return False
        return False

    def _fallback_find_unlinked_inbox(self, rule: ZoneRule, lib_path: Path) -> Optional[dict]:
        """Fallback lookup when a newly scraped item wasn't in the last InodeIndex snapshot."""
        code = parse_code(lib_path.name, rule.region) or parse_code(lib_path.parent.name, rule.region)
        if not code:
            return None
        in_root = Path(rule.local_inbox)
        if not in_root.is_dir():
            return None
        matches = []
        for p in in_root.glob("*.strm"):
            try:
                st = p.stat()
            except OSError:
                continue
            if st.st_nlink == 1 and code.lower() in p.name.lower():
                matches.append(p)
        if len(matches) != 1:
            return None
        inbox_p = matches[0]
        try:
            content = inbox_p.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            return None
        cloud_path = parse_cloud_path_from_strm(content, rule.cloud_inbox)
        return {
            "library_path": str(lib_path),
            "inbox_path": str(inbox_p),
            "cloud_path": cloud_path,
            "zone_name": rule.name,
        }

    def handle_delete_event(self, item_path: str, item_name: str = "", async_run: bool = True) -> Optional[dict]:
        """Entrypoint for Emby/Jellyfin library.deleted webhook events."""
        norm_path = (item_path or "").replace("\\", "/")
        if not norm_path.lower().endswith(".strm"):
            return None
        matched = self._match_zone(norm_path)
        if not matched:
            return None
        rule, local_lib_path = matched

        with self._lock:
            if local_lib_path in self._in_flight:
                return None
            self._in_flight.add(local_lib_path)

        if async_run:
            t = threading.Thread(
                target=self._process_after_cooldown,
                args=(rule, local_lib_path, item_name),
                daemon=True,
                name=f"cas-del-{Path(local_lib_path).name[:24]}",
            )
            t.start()
            return {"status": "SCHEDULED", "library_path": local_lib_path}
        return self._process_after_cooldown(rule, local_lib_path, item_name)

    def _make_record(
        self,
        status: str,
        zone: str,
        library_path: str,
        inbox_path: str = "",
        cloud_path: str = "",
        detail: str = "",
        item_name: str = "",
        cloud_size: int = 0,
    ) -> dict:
        rec: dict = {
            "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "status": status,
            "zone": zone,
            "library_path": library_path,
            "inbox_path": inbox_path,
            "cloud_path": cloud_path,
            "detail": detail,
        }
        if item_name:
            rec["item_name"] = item_name
        if int(cloud_size or 0) > 0:
            rec["cloud_size"] = int(cloud_size)
        return rec

    def _process_after_cooldown(self, rule: ZoneRule, local_lib_path: str, item_name: str) -> dict:
        try:
            if self.cooldown_seconds > 0:
                time.sleep(self.cooldown_seconds)

            lib_p = Path(local_lib_path)
            # Guard 1: confirm library file is actually gone
            if lib_p.exists():
                rec = self._make_record("SKIP_STILL_EXISTS", rule.name, local_lib_path, detail="冷却结束后成品库 STRM 仍存在，已跳过", item_name=item_name)
                self._log(f"[Deleter] SKIP_STILL_EXISTS {local_lib_path}")
                self._audit(rec)
                return rec

            # Guard 2a: check if another .strm exists in the same folder or cross-folder sibling (wash / actor rename)
            sibling_strms = [p for p in lib_p.parent.glob("*.strm") if p.is_file()] if lib_p.parent.is_dir() else []
            cross_strms = [] if sibling_strms else self._find_cross_folder_wash_strms(rule, lib_p)
            matched_strms = sibling_strms or cross_strms
            is_cross = bool(cross_strms) and not sibling_strms
            if matched_strms:
                if self._on_wash_detected:
                    try:
                        if self._on_wash_detected(rule, lib_p, matched_strms):
                            suffix = " (cross-folder)" if is_cross else ""
                            self._log(f"[Deleter] HANDED_OFF_TO_LTX{suffix} {local_lib_path} -> {matched_strms[0].name}")
                            return self._make_record(
                                "HANDED_OFF_TO_LTX",
                                rule.name,
                                local_lib_path,
                                detail=f"已交由 LTX 洗版模块自动验收并清理旧版：{matched_strms[0].name}",
                                item_name=item_name,
                            )
                    except Exception as exc:
                        self._log(f"[Deleter] wash handoff error for {local_lib_path}: {exc}")
                scope_hint = "跨目录（演员改名）" if is_cross else "同目录"
                rec = self._make_record(
                    "SKIP_WASH_SIBLING",
                    rule.name,
                    local_lib_path,
                    detail=f"{scope_hint}已存在新版 STRM（洗版/换源保护，未删 115）：{matched_strms[0].name}",
                    item_name=item_name,
                )
                suffix = " (cross-folder)" if is_cross else ""
                self._log(f"[Deleter] SKIP_WASH_SIBLING{suffix} {local_lib_path}")
                self._audit(rec)
                return rec

            # Guard 2b: check recent .ngi-wash-recycle activity for this code
            if self._has_recent_wash_activity(rule, lib_p):
                if self._on_wash_detected:
                    try:
                        if self._on_wash_detected(rule, lib_p, []):
                            self._log(f"[Deleter] HANDED_OFF_TO_LTX (recycle) {local_lib_path}")
                            return self._make_record(
                                "HANDED_OFF_TO_LTX",
                                rule.name,
                                local_lib_path,
                                detail="检测到洗版回收记录，已交由 LTX 洗版模块自动验收清理",
                                item_name=item_name,
                            )
                    except Exception as exc:
                        self._log(f"[Deleter] wash recycle handoff error for {local_lib_path}: {exc}")
                rec = self._make_record("SKIP_WASH_RECYCLE", rule.name, local_lib_path, detail="检测到近期洗版回收记录（保护不删 115）", item_name=item_name)
                self._log(f"[Deleter] SKIP_WASH_RECYCLE {local_lib_path}")
                self._audit(rec)
                return rec

            # Guard 2c: check if this code is actively tracked in SUBMITTED LTX wash queue
            is_active_wash = False
            if self._is_active_wash_fn:
                try:
                    is_active_wash = bool(self._is_active_wash_fn(rule, lib_p))
                except Exception as exc:
                    self._log(f"[Deleter] active wash check error for {local_lib_path}: {exc}")
            if is_active_wash:
                if self._on_wash_detected:
                    try:
                        if self._on_wash_detected(rule, lib_p, []):
                            self._log(f"[Deleter] HANDED_OFF_TO_LTX (active-wash) {local_lib_path}")
                            return self._make_record(
                                "HANDED_OFF_TO_LTX",
                                rule.name,
                                local_lib_path,
                                detail="命中在途 LTX 洗版队列，已交由洗版模块自动验收清理",
                                item_name=item_name,
                            )
                    except Exception as exc:
                        self._log(f"[Deleter] active wash handoff error for {local_lib_path}: {exc}")
                rec = self._make_record("SKIP_WASH_ACTIVE", rule.name, local_lib_path, detail="命中在途 LTX 洗版队列（保护不删 115）", item_name=item_name)
                self._log(f"[Deleter] SKIP_WASH_ACTIVE {local_lib_path}")
                self._audit(rec)
                return rec

            # Circuit Breaker: evaluated ONLY on confirmed non-wash delete events
            if not self._check_circuit_breaker():
                rec = self._make_record("CIRCUIT_BREAKER", rule.name, local_lib_path, detail=f"{self.breaker_window_seconds} 秒内删片超过 {self.breaker_max_events} 部，已自动熔断暂停", item_name=item_name)
                self._log(f"[Deleter] CIRCUIT_BREAKER tripped on {local_lib_path}")
                self._audit(rec)
                if self._should_notify_breaker():
                    trigger_target = item_name or local_lib_path
                    breaker_reason = (
                        f"在 {self.breaker_window_seconds} 秒内收到超过 {self.breaker_max_events} 条非洗版删片事件，"
                        "已自动熔断暂停云端删除！"
                    )
                    self._emit_notify(
                        "115成人STRM管家 · 批量删除熔断告警",
                        "\n".join([
                            NOTIFY_DIVIDER,
                            "🚨 触发熔断保护",
                            f"• 原因：{breaker_reason}",
                            f"• 触发：{trigger_target}",
                        ]),
                        blocks=[
                            ("🚨 触发熔断保护", f"原因：{breaker_reason}\n触发：{trigger_target}"),
                        ],
                    )
                return rec

            # Lookup inbox & cloud path from universal InodeIndex (with live fallback)
            entry = self.index.lookup_by_library_path(local_lib_path)
            if not entry:
                entry = self._fallback_find_unlinked_inbox(rule, lib_p)
            if not entry:
                rec = self._make_record("SKIP_NO_INDEX", rule.name, local_lib_path, detail="无硬链索引，安全跳过", item_name=item_name)
                self._log(f"[Deleter] SKIP_NO_INDEX {local_lib_path}")
                self._audit(rec)
                return rec

            inbox_p = Path(entry["inbox_path"])
            if not inbox_p.is_file():
                self.index.remove_by_library_path(local_lib_path)
                rec = self._make_record("SKIP_INBOX_GONE", rule.name, local_lib_path, inbox_path=str(inbox_p), detail="本地原 STRM 已不存在", item_name=item_name)
                self._audit(rec)
                return rec

            # Guard 3: Hardlink uniqueness check (st_nlink MUST be 1)
            nlink = inbox_p.stat().st_nlink
            if nlink != 1:
                rec = self._make_record("SKIP_STILL_LINKED", rule.name, local_lib_path, inbox_path=str(inbox_p), detail=f"本地原 STRM 仍存在其他硬链（硬链数={nlink}），安全跳过", item_name=item_name)
                self._log(f"[Deleter] SKIP_STILL_LINKED {inbox_p} nlink={nlink}")
                self._audit(rec)
                return rec

            # Re-read live .strm content to get authoritative 115 cloud path
            try:
                live_content = inbox_p.read_text(encoding="utf-8", errors="ignore")
            except OSError:
                live_content = ""
            cloud_path = parse_cloud_path_from_strm(live_content, rule.cloud_inbox) or entry.get("cloud_path")

            # Guard 4: Strict containment inside rule.cloud_inbox
            cloud_inbox_prefix = "/" + rule.cloud_inbox.strip("/") + "/"
            if not cloud_path or not cloud_path.startswith(cloud_inbox_prefix):
                rec = self._make_record("SKIP_PATH_OUTSIDE", rule.name, local_lib_path, inbox_path=str(inbox_p), cloud_path=str(cloud_path or ""), detail="解析出的 115 路径不在待刮削目录范围内，已安全拦截", item_name=item_name)
                self._log(f"[Deleter] SKIP_PATH_OUTSIDE {cloud_path}")
                self._audit(rec)
                return rec

            if self.dry_run:
                rec = self._make_record("DRY_DELETE", rule.name, local_lib_path, inbox_path=str(inbox_p), cloud_path=cloud_path, detail="演练模式：已精准匹配 115 源文件与本地硬链 STRM（未执行真实删除）", item_name=item_name)
                self._log(f"[Deleter] DRY_DELETE cloud={cloud_path} inbox={inbox_p}")
                self._audit(rec)
                movie_title = item_name or lib_p.stem
                self._emit_notify(
                    "115成人STRM管家 · 删片联动（演练模式）",
                    "\n".join([
                        NOTIFY_DIVIDER,
                        "🧪 演练命中详情",
                        f"• 影片：{movie_title}",
                        f"• 拟删 115：{cloud_path}",
                        f"• 拟删硬链：{inbox_p.name}",
                        "• 说明：当前为演练模式，未执行真实删除",
                    ]),
                    blocks=[
                        (
                            "🧪 演练命中详情",
                            f"影片：{movie_title}\n拟删 115：{cloud_path}\n拟删硬链：{inbox_p.name}\n说明：当前为演练模式，未执行真实删除",
                        ),
                    ],
                )
                return rec

            if not self.dav:
                rec = self._make_record("ERR_NO_WEBDAV", rule.name, local_lib_path, inbox_path=str(inbox_p), cloud_path=cloud_path, detail="未配置 CD2 WebDAV 连接信息", item_name=item_name)
                self._audit(rec)
                return rec

            # Execute single-file WebDAV DELETE (webdav.delete_file hard-refuses directories!)
            cloud_size = 0
            if hasattr(self.dav, "delete_file_with_size"):
                cloud_deleted, cloud_size = self.dav.delete_file_with_size(cloud_path, dry_run=False)
            else:
                cloud_deleted = self.dav.delete_file(cloud_path, dry_run=False)
            try:
                os.unlink(inbox_p)
            except FileNotFoundError:
                pass
            self.index.remove_by_library_path(local_lib_path)

            status = "DELETE_OK" if cloud_deleted else "DELETE_INBOX_ONLY"
            detail = "已同步删除 115 云端源文件，并清理本地原 STRM 文件" if cloud_deleted else "115 网盘里已没有该视频，已顺手清掉本地残留的 STRM 文件"
            rec = self._make_record(status, rule.name, local_lib_path, inbox_path=str(inbox_p), cloud_path=cloud_path, detail=detail, item_name=item_name, cloud_size=cloud_size)
            self._log(f"[Deleter] {status} cloud={cloud_path} inbox={inbox_p}")
            self._audit(rec)
            movie_title = item_name or lib_p.stem
            cloud_line = f"已删 115：{cloud_path}" if cloud_deleted else f"115 状态：云端已无此文件（{cloud_path}）"
            self._emit_notify(
                "115成人STRM管家 · 已联动清理云端",
                "\n".join([
                    NOTIFY_DIVIDER,
                    "🗑️ 清理结果",
                    f"• 影片：{movie_title}",
                    f"• {cloud_line}",
                    f"• 已删硬链：{inbox_p.name}",
                ]),
                blocks=[
                    (
                        "🗑️ 清理结果",
                        f"影片：{movie_title}\n{cloud_line}\n已删硬链：{inbox_p.name}",
                    ),
                ],
            )
            return rec
        except Exception as exc:
            rec = self._make_record("ERROR", rule.name, local_lib_path, detail=str(exc), item_name=item_name)
            self._log(f"[Deleter] ERROR {local_lib_path}: {exc}")
            self._audit(rec)
            return rec
        finally:
            with self._lock:
                self._in_flight.discard(local_lib_path)
