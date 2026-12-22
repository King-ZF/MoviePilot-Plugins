"""CloudAdultStrm — Universal MoviePilot v3 plugin for 115 Adult STRM pipelines.

Combines:
1. Cloud staging sanitization & flat inbox move (WebDAV, zero FUSE, never deletes dirs)
2. Emby/Jellyfin library.deleted -> safe 115 source & inbox STRM deletion (4 safety guards)
3. 3-way local inbox <-> library hardlink <-> NFO/artwork health auditor
4. Visual MP v3 configuration & audit dashboard
"""
from __future__ import annotations

import json
import re
import threading
import time
from datetime import datetime
from pathlib import Path, PurePosixPath
from typing import Any, Dict, List, Optional, Tuple

from apscheduler.triggers.cron import CronTrigger

from app import schemas
from app.plugins import _PluginBase
from app.schemas.types import EventType, MessageType

try:
    from app.schemas.types import NotificationChannel
except ImportError:  # pragma: no cover - fallback for minimal test stubs
    NotificationChannel = None  # type: ignore[assignment]

try:
    from app.schemas.message import NotificationBlock, NotificationContent
except ImportError:  # pragma: no cover - fallback for minimal test stubs
    NotificationBlock = None  # type: ignore[assignment]
    NotificationContent = None  # type: ignore[assignment]

from app.sdk.events import Event, eventmanager
from app.sdk.logging import logger

from .avdb_client import AVdbClient, fetch_emby_dates_by_path
from .cloud_upgrade import (
    DEFAULT_OLD_CRACK_KEYWORDS as DEFAULT_CU_OLD_CRACK_KEYWORDS,
    DEFAULT_TARGET_KEYWORDS as DEFAULT_CU_TARGET_KEYWORDS,
    ST_COMPLETED,
    ST_CONFIRMED,
    ST_EXECUTING,
    ST_FAILED,
    ST_NEEDS_REVIEW,
    ST_PENDING,
    ST_READY,
    ST_RESTORED,
    ST_ROLLBACK_FAILED,
    ST_ROLLED_BACK,
    ST_SKIP,
    ST_UP_TO_DATE,
    CloudPathPolicyError,
    CloudUpgradeStore,
    CloudUpgrader,
)
from .deleter import SafeCloudDeleter
from .inode_index import InodeIndex
from .inspector import HealthInspector
from .ltx_upgrader import (
    DEFAULT_LTX_ALREADY_KEYWORDS,
    DEFAULT_LTX_EXCLUDE_PREFIXES,
    DEFAULT_LTX_SEARCH_KEYWORDS,
    DEFAULT_OLD_CRACK_KEYWORDS,
    LtxUpgrader,
    LtxUpgradeStore,
    parse_csv_tokens,
    read_movie_nfo_meta,
)
from .models import OrganizeStats, ZoneRule, build_zone_rules_from_config, parse_zone_rules
from .organizer import CloudOrganizer
from .sanitizer import DEFAULT_EXTRA_JUNK_KEYWORDS, parse_code
from .webdav import WebDAVClient

MAX_AUDIT_ITEMS = 80
MAX_DAILY_GROUPS = 14
MAX_LTX_HISTORY_ROWS = 2000
MAX_LTX_CANDIDATE_ROWS = 200
NOTIFY_DIVIDER = "━━━━━━━━━━━━━━"


class CloudAdultStrm(_PluginBase):
    """115 成人 STRM 自动化管家（云端清洗转移 + Emby 删片联动清 115 + 健康巡检 + LTX 破解洗版）。"""

    plugin_name = "115成人STRM管家"
    plugin_desc = "无FUSE云端清洗转移、Emby/Jellyfin删片精准联动清115源文件、三端一致性巡检、AVdb LTX 破解洗版升级。"
    plugin_icon = "https://raw.githubusercontent.com/ZACKLZ/MoviePilot-Plugins/main/icons/CloudAdultStrm.png?v=2"
    plugin_version = "2.3.1"
    plugin_author = "ZACKLZ"
    author_url = "https://github.com/ZACKLZ"
    plugin_config_prefix = "cloudadultstrm_"
    plugin_order = 25
    auth_level = 1

    # Post-LTX adaptive backoff organize schedule (seconds after LTX submit: +2m/+10m/+30m/+60m/+120m)
    POST_LTX_ORGANIZE_DELAYS: Tuple[float, ...] = (120.0, 600.0, 1800.0, 3600.0, 7200.0)

    # Runtime state
    _enabled: bool = False
    _notify: bool = True
    _notify_channel: str = ""
    _notify_mtype: str = "Plugin"
    _webdav_url: str = ""
    _webdav_user: str = ""
    _webdav_pass: str = ""
    _zone_rules_raw: str = ""
    _rules: List[ZoneRule] = []

    # Module 1: Cloud Organizer
    _organize_enabled: bool = False
    _organize_dry_run: bool = True
    _organize_cron: str = "0 */4 * * *"
    _small_ad_mb: int = 40
    _extra_keep_tokens: str = ""
    _extra_junk_keywords: str = ""

    # Module 2: Emby/Jellyfin Delete Sync
    _delete_enabled: bool = False
    _delete_dry_run: bool = True
    _delete_cooldown: int = 15
    _wash_guard_seconds: int = 300
    _breaker_window: int = 60
    _breaker_max: int = 5

    # Module 3: Health Inspector
    _inspect_enabled: bool = False
    _inspect_cron: str = "0 15 * * *"
    _inspect_ignore_keywords: str = "behind the scenes,-cd2,-cd3"
    _inspect_only_on_issue: bool = True

    # Module 4 (v2.0): AVdb LTX Crack Upgrader
    _ltx_enabled: bool = False
    _ltx_dry_run: bool = True
    _ltx_cron: str = "30 15 * * *"
    _avdb_url: str = ""
    _avdb_user: str = ""
    _avdb_pass: str = ""
    _avdb_token: str = ""
    _avdb_downloader: str = "clouddrive"
    _ltx_upgrade_censored: bool = True
    _ltx_upgrade_old_crack: bool = True
    _ltx_cleanup_old: bool = True
    _ltx_cutoff_date: str = ""
    _ltx_search_keywords: str = DEFAULT_LTX_SEARCH_KEYWORDS
    _ltx_already_keywords: str = DEFAULT_LTX_ALREADY_KEYWORDS
    _ltx_old_crack_keywords: str = DEFAULT_OLD_CRACK_KEYWORDS
    _ltx_exclude_prefixes: str = DEFAULT_LTX_EXCLUDE_PREFIXES
    _ltx_batch_limit: int = 5
    _ltx_emby_url: str = ""
    _ltx_emby_api_key: str = ""

    # Module 5 (v2.2.0): Direct 115 Cloud Upgrade (pure WebDAV, no STRM/NFO/Emby)
    _cu_enabled: bool = False
    _cu_dry_run: bool = True
    _cu_target_root: str = ""
    _cu_temp_root: str = ""
    _cu_backup_root: str = ""
    _cu_recursive: bool = True
    _cu_region: str = "JP"
    _cu_target_keywords: str = DEFAULT_CU_TARGET_KEYWORDS
    _cu_old_crack_keywords: str = DEFAULT_CU_OLD_CRACK_KEYWORDS
    _cu_upgrade_censored: bool = True
    _cu_upgrade_old_crack: bool = True
    _cu_cron: str = "0 4 * * *"
    _cu_max_per_run: int = 5
    _cu_max_concurrency: int = 1
    _cu_request_interval: float = 0.5
    _cu_max_retries: int = 2
    _cu_task_timeout: int = 900
    _cu_breaker_threshold: int = 3
    _cu_require_manual_confirm: bool = True
    _cu_submit_candidates: bool = False
    _cu_dashboard_status: str = ""
    _cu_exclude_dirs: str = ""
    _cu_dav_root_prefix: str = "/115open"
    _cu_cd2_root_prefix: str = "/115open"
    _cu_cd2_token_root: str = ""
    _cu_rename_subtitles: bool = True

    # Helpers
    _index: Optional[InodeIndex] = None
    _ltx_store: Optional[LtxUpgradeStore] = None
    _cu_store: Optional[CloudUpgradeStore] = None
    _deleter: Optional[SafeCloudDeleter] = None
    _cu_lock = threading.Lock()
    _cu_stop_event: Optional[threading.Event] = None
    _organize_lock = threading.Lock()
    _ltx_lock = threading.Lock()
    _post_ltx_stop_event: Optional[threading.Event] = None
    _avdb_ltx_cache_ts: float = 0.0
    _avdb_ltx_cache_codes: set = set()

    def init_plugin(self, config: Optional[dict] = None) -> None:
        config = config or {}
        if self._post_ltx_stop_event is not None:
            self._post_ltx_stop_event.set()
        self._post_ltx_stop_event = threading.Event()
        if self._cu_stop_event is not None:
            self._cu_stop_event.set()
        self._cu_stop_event = threading.Event()

        self._enabled = bool(config.get("enabled", False))
        self._notify = bool(config.get("notify", True))
        self._notify_channel = (config.get("notify_channel") or "").strip()
        self._notify_mtype = (config.get("notify_mtype") or "Plugin").strip() or "Plugin"
        self._webdav_url = (config.get("webdav_url") or "").strip()
        self._webdav_user = (config.get("webdav_user") or "").strip()
        self._webdav_pass = config.get("webdav_pass") or ""
        self._zone_rules_raw = config.get("zone_rules") or ""
        self._rules = build_zone_rules_from_config(config)

        # Module 1
        self._organize_enabled = bool(config.get("organize_enabled", False))
        self._organize_dry_run = bool(config.get("organize_dry_run", True))
        self._organize_cron = (config.get("organize_cron") or "0 */4 * * *").strip()
        self._small_ad_mb = int(config.get("small_ad_mb") or 40)
        self._extra_keep_tokens = config.get("extra_keep_tokens") or ""
        self._extra_junk_keywords = config.get("extra_junk_keywords") or ""

        # Module 2
        self._delete_enabled = bool(config.get("delete_enabled", False))
        self._delete_dry_run = bool(config.get("delete_dry_run", True))
        self._delete_cooldown = int(config.get("delete_cooldown") or 15)
        self._wash_guard_seconds = int(config.get("wash_guard_seconds") or 300)
        self._breaker_window = int(config.get("breaker_window") or 60)
        self._breaker_max = int(config.get("breaker_max") or 5)

        # Module 3
        self._inspect_enabled = bool(config.get("inspect_enabled", False))
        self._inspect_cron = (config.get("inspect_cron") or "0 15 * * *").strip()
        self._inspect_ignore_keywords = config.get("inspect_ignore_keywords") or "behind the scenes,-cd2,-cd3"
        self._inspect_only_on_issue = bool(config.get("inspect_only_on_issue", True))

        # Module 4 (v2.0): AVdb LTX Crack Upgrader
        self._ltx_enabled = bool(config.get("ltx_enabled", False))
        self._ltx_dry_run = bool(config.get("ltx_dry_run", True))
        self._ltx_cron = (config.get("ltx_cron") or "30 15 * * *").strip()
        self._avdb_url = (config.get("avdb_url") or "").strip()
        self._avdb_user = (config.get("avdb_user") or "").strip()
        self._avdb_pass = config.get("avdb_pass") or ""
        self._avdb_token = (config.get("avdb_token") or "").strip()
        self._avdb_downloader = (config.get("avdb_downloader") or "clouddrive").strip()
        self._ltx_upgrade_censored = bool(config.get("ltx_upgrade_censored", True))
        self._ltx_upgrade_old_crack = bool(config.get("ltx_upgrade_old_crack", True))
        self._ltx_cleanup_old = bool(config.get("ltx_cleanup_old", True))
        self._ltx_cutoff_date = (config.get("ltx_cutoff_date") or "").strip()
        self._ltx_search_keywords = config.get("ltx_search_keywords") or DEFAULT_LTX_SEARCH_KEYWORDS
        self._ltx_already_keywords = config.get("ltx_already_keywords") or DEFAULT_LTX_ALREADY_KEYWORDS
        self._ltx_old_crack_keywords = config.get("ltx_old_crack_keywords") or DEFAULT_OLD_CRACK_KEYWORDS
        self._ltx_exclude_prefixes = config.get("ltx_exclude_prefixes") or DEFAULT_LTX_EXCLUDE_PREFIXES
        self._ltx_batch_limit = max(1, int(config.get("ltx_batch_limit") or 5))
        self._ltx_emby_url = (config.get("ltx_emby_url") or "").strip()
        self._ltx_emby_api_key = (config.get("ltx_emby_api_key") or "").strip()

        # Module 5: Direct 115 Cloud Upgrade (disabled by default, pure WebDAV)
        self._cu_enabled = bool(config.get("cu_enabled", False))
        self._cu_dry_run = bool(config.get("cu_dry_run", True))
        self._cu_target_root = (config.get("cu_target_root") or "").strip()
        self._cu_temp_root = (config.get("cu_temp_root") or "").strip()
        self._cu_backup_root = (config.get("cu_backup_root") or "").strip()
        self._cu_recursive = bool(config.get("cu_recursive", True))
        self._cu_region = (config.get("cu_region") or "JP").strip().upper() or "JP"
        self._cu_target_keywords = config.get("cu_target_keywords") or DEFAULT_CU_TARGET_KEYWORDS
        self._cu_old_crack_keywords = config.get("cu_old_crack_keywords") or DEFAULT_CU_OLD_CRACK_KEYWORDS
        self._cu_upgrade_censored = bool(config.get("cu_upgrade_censored", True))
        self._cu_upgrade_old_crack = bool(config.get("cu_upgrade_old_crack", True))
        self._cu_cron = (config.get("cu_cron") or "0 4 * * *").strip()
        self._cu_max_per_run = max(1, int(config.get("cu_max_per_run") or 5))
        self._cu_max_concurrency = max(1, int(config.get("cu_max_concurrency") or 1))
        self._cu_request_interval = max(0.0, float(config.get("cu_request_interval") or 0.5))
        self._cu_max_retries = max(0, int(config.get("cu_max_retries") or 2))
        self._cu_task_timeout = max(30, int(config.get("cu_task_timeout") or 900))
        self._cu_breaker_threshold = max(1, int(config.get("cu_breaker_threshold") or 3))
        self._cu_require_manual_confirm = bool(config.get("cu_require_manual_confirm", True))
        self._cu_submit_candidates = bool(config.get("cu_submit_candidates", False))
        self._cu_dashboard_status = (config.get("cu_dashboard_status") or "").strip()
        self._cu_exclude_dirs = config.get("cu_exclude_dirs") or ""
        if "cu_dav_root_prefix" in config:
            self._cu_dav_root_prefix = (config.get("cu_dav_root_prefix") or "").strip()
        else:
            self._cu_dav_root_prefix = "/115open"
        if "cu_cd2_root_prefix" in config:
            self._cu_cd2_root_prefix = (config.get("cu_cd2_root_prefix") or "").strip()
        else:
            self._cu_cd2_root_prefix = "/115open"
        self._cu_cd2_token_root = (config.get("cu_cd2_token_root") or "").strip()
        self._cu_rename_subtitles = bool(config.get("cu_rename_subtitles", True))

        # Initialize SQLite stores
        data_dir = Path(self.get_data_path())
        self._index = InodeIndex(data_dir / "inode_index.db")
        self._ltx_store = LtxUpgradeStore(data_dir / "ltx_upgrade.db")
        self._cu_store = CloudUpgradeStore(data_dir / "cloud_upgrade.db")

        dav = self._build_dav()
        self._deleter = SafeCloudDeleter(
            rules=self._rules,
            index=self._index,
            dav=dav,
            dry_run=self._delete_dry_run,
            cooldown_seconds=self._delete_cooldown,
            wash_guard_seconds=self._wash_guard_seconds,
            breaker_window_seconds=self._breaker_window,
            breaker_max_events=self._breaker_max,
            logger_fn=lambda msg: logger.info(f"[CloudAdultStrm] {msg}"),
            audit_fn=self._append_delete_audit,
            notify_fn=self._send_notify,
            on_wash_detected=self._on_wash_handoff_to_ltx,
            is_active_wash_fn=self._is_active_ltx_wash,
        )

        # Handle one-click immediate actions (reset flags after triggering)
        run_org_now = bool(config.get("run_organize_now", False))
        run_idx_now = bool(config.get("run_rebuild_index_now", False))
        run_ins_now = bool(config.get("run_inspect_now", False))
        run_ltx_now = bool(config.get("run_ltx_now", False))
        if run_org_now or run_idx_now or run_ins_now or run_ltx_now:
            config["run_organize_now"] = False
            config["run_rebuild_index_now"] = False
            config["run_inspect_now"] = False
            config["run_ltx_now"] = False
            self.update_config(config)
            if run_idx_now:
                threading.Thread(target=self.rebuild_inode_index, daemon=True).start()
            if run_org_now:
                threading.Thread(target=self.run_organize_task, daemon=True).start()
            if run_ins_now:
                threading.Thread(target=self.run_inspect_task, daemon=True).start()
            if run_ltx_now:
                threading.Thread(target=self.run_ltx_upgrade_task, daemon=True).start()

        # Module 5 one-click actions (reset flags immediately so saving settings never re-triggers them)
        cu_actions = (
            "run_cu_test_now",
            "run_cu_scan_now",
            "run_cu_dry_report_now",
            "run_cu_confirm_all_now",
            "run_cu_execute_now",
            "run_cu_pause_now",
            "run_cu_resume_now",
            "run_cu_recover_now",
            "run_cu_restore_now",
        )
        triggered_cu = [k for k in cu_actions if bool(config.get(k, False))]
        if triggered_cu:
            for k in cu_actions:
                config[k] = False
            self.update_config(config)
            restore_task_id = str(config.get("cu_restore_task_id") or "").strip()
            if "run_cu_test_now" in triggered_cu:
                threading.Thread(target=self.run_cloud_upgrade_test_task, daemon=True).start()
            if "run_cu_scan_now" in triggered_cu:
                threading.Thread(target=self.run_cloud_upgrade_scan_task, daemon=True).start()
            if "run_cu_dry_report_now" in triggered_cu:
                threading.Thread(
                    target=lambda: self.run_cloud_upgrade_scan_task(dry_run_override=True),
                    daemon=True,
                ).start()
            if "run_cu_confirm_all_now" in triggered_cu:
                threading.Thread(target=self.run_cloud_upgrade_confirm_all, daemon=True).start()
            if "run_cu_execute_now" in triggered_cu:
                threading.Thread(target=self.run_cloud_upgrade_execute_task, daemon=True).start()
            if "run_cu_pause_now" in triggered_cu:
                self.run_cloud_upgrade_pause(True)
            if "run_cu_resume_now" in triggered_cu:
                self.run_cloud_upgrade_pause(False)
            if "run_cu_recover_now" in triggered_cu:
                threading.Thread(target=self.run_cloud_upgrade_recover_task, daemon=True).start()
            if "run_cu_restore_now" in triggered_cu:
                threading.Thread(
                    target=lambda: self.run_cloud_upgrade_restore_task(restore_task_id),
                    daemon=True,
                ).start()

    def _build_avdb(self) -> Optional[AVdbClient]:
        if not self._avdb_url:
            return None
        return AVdbClient(
            base_url=self._avdb_url,
            username=self._avdb_user,
            password=self._avdb_pass,
            token=self._avdb_token,
        )

    def _build_dav(self, retries: int = 4) -> Optional[WebDAVClient]:
        if not self._webdav_url:
            return None
        return WebDAVClient(
            base_url=self._webdav_url,
            username=self._webdav_user,
            password=self._webdav_pass,
            retries=retries,
        )

    def _resolve_notify_channel(self):
        name = (self._notify_channel or "").strip()
        if not name or NotificationChannel is None:
            return None
        ch = getattr(NotificationChannel, name, None)
        if ch is not None:
            return ch
        low = name.lower()
        try:
            for member in NotificationChannel:  # type: ignore[union-attr]
                if member.name.lower() == low or str(member.value).lower() == low:
                    return member
        except TypeError:
            pass
        logger.warning(f"[CloudAdultStrm] 未知通知渠道配置 '{name}'，将回退到 MP 全局路由")
        return None

    def _resolve_notify_mtype(self):
        name = (self._notify_mtype or "Plugin").strip() or "Plugin"
        mt = getattr(MessageType, name, None)
        if mt is not None:
            return mt
        return MessageType.Plugin

    @staticmethod
    def _build_rich_content(
        title: str,
        blocks: Optional[List[Tuple[Optional[str], Optional[str]]]],
    ) -> Any:
        if not blocks or NotificationContent is None or NotificationBlock is None:
            return None
        nb_list = [
            NotificationBlock(title=t, text=b)
            for t, b in blocks
            if t is not None or b is not None
        ]
        if not nb_list:
            return None
        return NotificationContent(title=title, blocks=nb_list)

    def _send_notify(
        self,
        title: str,
        text: str,
        blocks: Optional[List[Tuple[Optional[str], Optional[str]]]] = None,
    ) -> None:
        if not self._notify:
            return
        try:
            kwargs: Dict[str, Any] = {
                "mtype": self._resolve_notify_mtype(),
                "title": title,
                "text": text,
            }
            channel = self._resolve_notify_channel()
            if channel is not None:
                kwargs["channel"] = channel
            rich = self._build_rich_content(title, blocks)
            if rich is not None:
                kwargs["rich_content"] = rich
            self.post_message(**kwargs)
        except Exception as exc:
            logger.warning(f"[CloudAdultStrm] Notification failed: {exc}")

    _ORG_ACTION_PRIORITY: Dict[str, int] = {
        "ERROR": 0,
        "QUARANTINE": 1,
        "DRY_QUARANTINE": 1,
        "MOVE_OK": 2,
        "MOVED": 2,
        "DRY_MOVE": 2,
        "UNPARSED": 3,
        "SKIP_EXISTS": 4,
        "EXISTS": 4,
        "CLEAN_SUMMARY": 5,
        "DRY_CLEAN_SUMMARY": 5,
        "DEL_JUNK": 6,
        "DRY_DEL_JUNK": 6,
        "DEL_EMPTY_DIR": 7,
        "DRY_DEL_EMPTY_DIR": 7,
    }

    @staticmethod
    def _format_clean_note(junk_cnt: int, dir_cnt: int, prefix: str = "") -> str:
        parts: List[str] = []
        if junk_cnt > 0:
            parts.append(f"清杂 {junk_cnt} 项")
        if dir_cnt > 0:
            parts.append(f"清空目录 {dir_cnt} 个")
        if not parts:
            return ""
        body = " · ".join(parts)
        return f"{prefix}{body}" if prefix else body

    @classmethod
    def _compact_organize_run_events(cls, events: List[dict]) -> List[dict]:
        """Fold companion junk/empty-dir events into primary move rows and sort by priority."""
        if not events:
            return []

        junk_groups: Dict[Tuple[str, bool, str], List[dict]] = {}
        dir_groups: Dict[Tuple[str, bool, str], List[dict]] = {}
        primary: List[dict] = []

        for ev in events:
            act = str(ev.get("action") or "")
            zone = str(ev.get("zone") or "")
            src = str(ev.get("src") or "").rstrip("/")
            if act in ("DEL_JUNK", "DRY_DEL_JUNK"):
                is_dry = act == "DRY_DEL_JUNK"
                parent = str(PurePosixPath(src).parent) if src else ""
                junk_groups.setdefault((zone, is_dry, parent), []).append(ev)
            elif act in ("DEL_EMPTY_DIR", "DRY_DEL_EMPTY_DIR"):
                is_dry = act == "DRY_DEL_EMPTY_DIR"
                dir_groups.setdefault((zone, is_dry, src), []).append(ev)
            else:
                primary.append(dict(ev))

        consumed_junk: set = set()
        consumed_dirs: set = set()
        out: List[dict] = []

        for item in primary:
            act = str(item.get("action") or "")
            zone = str(item.get("zone") or "")
            if act in ("MOVE_OK", "MOVED", "DRY_MOVE"):
                is_dry = act == "DRY_MOVE"
                src = str(item.get("src") or "").rstrip("/")
                parent = str(PurePosixPath(src).parent) if src else ""
                key = (zone, is_dry, parent)
                j_cnt = len(junk_groups.get(key, [])) if key not in consumed_junk else 0
                d_cnt = len(dir_groups.get(key, [])) if key not in consumed_dirs else 0
                if j_cnt or d_cnt:
                    if j_cnt:
                        consumed_junk.add(key)
                        item["junk_count"] = int(item.get("junk_count") or 0) + j_cnt
                    if d_cnt:
                        consumed_dirs.add(key)
                        item["cleaned_dir_count"] = int(item.get("cleaned_dir_count") or 0) + d_cnt
                    note = cls._format_clean_note(j_cnt, d_cnt, prefix="顺带")
                    existing_detail = str(item.get("detail") or "").strip()
                    if note and note not in existing_detail:
                        item["detail"] = f"{existing_detail} · {note}" if existing_detail else note
            elif act in ("SKIP_EXISTS", "EXISTS"):
                item["skip_count"] = int(item.get("skip_count") or 1)
            out.append(item)

        leftover_buckets: Dict[Tuple[str, bool], Dict[str, Any]] = {}
        for key, j_list in junk_groups.items():
            if key in consumed_junk:
                continue
            zone, is_dry, _ = key
            b = leftover_buckets.setdefault((zone, is_dry), {"junk": 0, "dirs": 0, "time": "", "sample": ""})
            b["junk"] += len(j_list)
            if not b["time"] and j_list[0].get("time"):
                b["time"] = str(j_list[0].get("time"))
            if not b["sample"] and j_list[0].get("src"):
                b["sample"] = str(j_list[0].get("src"))

        for key, d_list in dir_groups.items():
            if key in consumed_dirs:
                continue
            zone, is_dry, _ = key
            b = leftover_buckets.setdefault((zone, is_dry), {"junk": 0, "dirs": 0, "time": "", "sample": ""})
            b["dirs"] += len(d_list)
            if not b["time"] and d_list[0].get("time"):
                b["time"] = str(d_list[0].get("time"))
            if d_list[-1].get("src"):
                b["sample"] = str(d_list[-1].get("src"))

        for (zone, is_dry), b in leftover_buckets.items():
            out.append(
                {
                    "time": b["time"],
                    "action": "DRY_CLEAN_SUMMARY" if is_dry else "CLEAN_SUMMARY",
                    "zone": zone,
                    "src": b["sample"],
                    "dest": "",
                    "detail": cls._format_clean_note(b["junk"], b["dirs"]),
                    "junk_count": b["junk"],
                    "cleaned_dir_count": b["dirs"],
                }
            )

        out.sort(key=lambda e: cls._ORG_ACTION_PRIORITY.get(str(e.get("action") or ""), 9))
        return out

    @classmethod
    def _prepare_organize_display_records(cls, org_audit: List[dict]) -> List[dict]:
        """Pure read-time deduplication, companion folding, and per-batch priority ordering."""
        if not org_audit:
            return []

        skip_counts: Dict[Tuple[str, str], int] = {}
        for rec in org_audit:
            if rec.get("action") in ("SKIP_EXISTS", "EXISTS"):
                key = (str(rec.get("src") or "").rstrip("/"), str(rec.get("dest") or "").rstrip("/"))
                skip_counts[key] = skip_counts.get(key, 0) + int(rec.get("skip_count") or 1)

        seen_skips: set = set()
        batch_order: List[str] = []
        batches: Dict[str, List[dict]] = {}

        for rec in org_audit:
            item = dict(rec)
            act = str(item.get("action") or "")
            if act in ("SKIP_EXISTS", "EXISTS"):
                key = (str(item.get("src") or "").rstrip("/"), str(item.get("dest") or "").rstrip("/"))
                if key in seen_skips:
                    continue
                seen_skips.add(key)
                total = skip_counts.get(key, int(item.get("skip_count") or 1))
                item["skip_count"] = total
                cur_detail = str(item.get("detail") or "")
                if total > 1 and (
                    not cur_detail
                    or cur_detail.startswith("已连续跳过")
                    or cur_detail == "目标目录已有同名文件，源目录未动"
                ):
                    item["detail"] = f"已连续跳过 {total} 次（源目录滞留同名文件，请核查）"

            batch_key = str(item.get("time") or "")[:16]
            if batch_key not in batches:
                batch_order.append(batch_key)
                batches[batch_key] = []
            batches[batch_key].append(item)

        result: List[dict] = []
        for bk in batch_order:
            result.extend(cls._compact_organize_run_events(batches[bk]))
        return result

    def _append_organize_audit(self, events: List[dict]) -> None:
        if not events:
            return
        cur = [dict(r) for r in (self.get_data("organize_audit") or [])]

        resolved_dests = {
            str(e.get("dest") or "").rstrip("/")
            for e in events
            if e.get("action") in ("MOVE_OK", "MOVED") and e.get("dest")
        }
        resolved_srcs = {
            str(e.get("src") or "").rstrip("/")
            for e in events
            if e.get("action") in ("MOVE_OK", "MOVED") and e.get("src")
        }

        existing_skip_counts: Dict[Tuple[str, str], int] = {}
        for r in cur:
            if r.get("action") in ("SKIP_EXISTS", "EXISTS"):
                key = (str(r.get("src") or "").rstrip("/"), str(r.get("dest") or "").rstrip("/"))
                existing_skip_counts[key] = existing_skip_counts.get(key, 0) + int(r.get("skip_count") or 1)

        incoming_skip_keys: set = set()
        new_items: List[dict] = []
        for ev in events:
            item = dict(ev)
            act = str(item.get("action") or "")
            if act in ("SKIP_EXISTS", "EXISTS"):
                key = (str(item.get("src") or "").rstrip("/"), str(item.get("dest") or "").rstrip("/"))
                if key in incoming_skip_keys:
                    for prev_item in new_items:
                        if prev_item.get("action") in ("SKIP_EXISTS", "EXISTS") and (
                            str(prev_item.get("src") or "").rstrip("/"),
                            str(prev_item.get("dest") or "").rstrip("/"),
                        ) == key:
                            prev_item["skip_count"] = int(prev_item.get("skip_count") or 1) + int(item.get("skip_count") or 1)
                            prev_item["detail"] = f"已连续跳过 {prev_item['skip_count']} 次（源目录滞留同名文件，请核查）"
                            break
                    continue
                incoming_skip_keys.add(key)
                count = existing_skip_counts.get(key, 0) + int(item.get("skip_count") or 1)
                item["skip_count"] = count
                item["detail"] = (
                    f"已连续跳过 {count} 次（源目录滞留同名文件，请核查）"
                    if count > 1
                    else str(item.get("detail") or "")
                )
            new_items.append(item)

        remaining_cur: List[dict] = []
        seen_old_skips: set = set()
        for r in cur:
            act = str(r.get("action") or "")
            if act in ("SKIP_EXISTS", "EXISTS"):
                src_n = str(r.get("src") or "").rstrip("/")
                dest_n = str(r.get("dest") or "").rstrip("/")
                key = (src_n, dest_n)
                if key in incoming_skip_keys or dest_n in resolved_dests or src_n in resolved_srcs:
                    continue
                if key in seen_old_skips:
                    continue
                seen_old_skips.add(key)
                total = existing_skip_counts.get(key, int(r.get("skip_count") or 1))
                r["skip_count"] = total
                if total > 1:
                    r["detail"] = f"已连续跳过 {total} 次（源目录滞留同名文件，请核查）"
            remaining_cur.append(r)

        merged = (new_items + remaining_cur)[:MAX_AUDIT_ITEMS]
        self.save_data("organize_audit", merged)

    def _build_ltx_upgrader(self, avdb=None, emby_dates: Optional[Dict[str, int]] = None) -> LtxUpgrader:
        return LtxUpgrader(
            rules=self._rules,
            store=self._ltx_store,
            index=self._index,
            avdb=avdb,
            dav=self._build_dav(),
            dry_run=self._ltx_dry_run,
            upgrade_censored=self._ltx_upgrade_censored,
            upgrade_old_crack=self._ltx_upgrade_old_crack,
            cleanup_old_after_upgrade=self._ltx_cleanup_old,
            cutoff_date=self._ltx_cutoff_date,
            ltx_search_keywords=self._ltx_search_keywords,
            already_ltx_keywords=self._ltx_already_keywords,
            old_crack_keywords=self._ltx_old_crack_keywords,
            exclude_prefixes=self._ltx_exclude_prefixes,
            downloader=self._avdb_downloader,
            batch_limit=self._ltx_batch_limit,
            emby_dates=emby_dates or {},
            logger_fn=lambda msg: logger.info(f"[CloudAdultStrm] {msg}"),
        )

    def _finalize_ltx_code(self, rule: ZoneRule, code: str, candidate_dir: Path, allow_retry: bool = True) -> bool:
        if not self._ltx_store or not self._index:
            return False
        with self._ltx_lock:
            upgrader = self._build_ltx_upgrader()
            rep = upgrader.complete_single_code(rule, code, candidate_dir=candidate_dir)
        if rep.completed_replacements > 0:
            ev = rep.events[0] if rep.events else {}
            title, text, blocks = self._format_ltx_single_complete_notify(code, ev)
            self._send_notify(title, text, blocks=blocks)
            return True
        if allow_retry:
            def _delayed():
                time.sleep(30)
                try:
                    self._finalize_ltx_code(rule, code, candidate_dir, allow_retry=False)
                except Exception as exc:
                    logger.warning(f"[CloudAdultStrm] LTX 延迟验收 {code} 异常：{exc}")
            threading.Thread(target=_delayed, daemon=True, name=f"cas-ltx-fin-{code[:16]}").start()
        return False

    def _is_active_ltx_wash(self, rule: ZoneRule, lib_p: Path) -> bool:
        """Return True if lib_p belongs to a SUBMITTED LTX wash task in this zone."""
        if not self._ltx_enabled or not self._ltx_store:
            return False
        code = parse_code(lib_p.name, rule.region) or parse_code(lib_p.parent.name, rule.region)
        if not code:
            return False
        row = self._ltx_store.get(code.upper())
        return bool(row and row.get("status") == "SUBMITTED" and row.get("zone_name") == rule.name)

    def _on_wash_handoff_to_ltx(self, rule: ZoneRule, lib_p: Path, sibling_strms: List[Path]) -> bool:
        """Event-driven handoff: when Emby delete event is caused by an active LTX wash, finalize it immediately
        and keep Emby delete audit table clean of wash noise."""
        if not self._ltx_enabled or not self._ltx_store:
            return False
        code = (
            parse_code(lib_p.name, rule.region)
            or parse_code(lib_p.parent.name, rule.region)
            or (parse_code(sibling_strms[0].name, rule.region) if sibling_strms else "")
        )
        if not code:
            return False
        row = self._ltx_store.get(code.upper())
        if not row or row.get("status") != "SUBMITTED":
            return False
        target_dir = sibling_strms[0].parent if sibling_strms else lib_p.parent
        self._finalize_ltx_code(rule, code.upper(), target_dir, allow_retry=True)
        return True

    def _append_delete_audit(self, record: dict) -> None:
        cur = self.get_data("delete_audit") or []
        merged = ([record] + cur)[:MAX_AUDIT_ITEMS]
        self.save_data("delete_audit", merged)

    # ------------------------------------------------------------------
    # Scheduled / On-Demand Tasks
    # ------------------------------------------------------------------
    def rebuild_inode_index(self) -> dict:
        if not self._index or not self._rules:
            return {}
        summary = self._index.rebuild(self._rules)
        logger.info(f"[CloudAdultStrm] Inode index rebuilt: {summary}")
        return summary

    def _collect_ltx_tag_codes(self) -> set:
        """Collect codes known to be LTX downloads (from local upgrade queue + cached AVdb all-site LTX log)."""
        codes = set()
        if self._ltx_store:
            for row in self._ltx_store.list_by_status("SUBMITTED"):
                if row.get("code"):
                    codes.add(str(row["code"]).upper())
        now = time.time()
        if self._avdb_url and (self._avdb_pass or self._avdb_token):
            if now - self._avdb_ltx_cache_ts > 300:
                avdb = self._build_avdb()
                if avdb:
                    try:
                        kws = parse_csv_tokens(self._ltx_search_keywords) or ["LTX"]
                        self._avdb_ltx_cache_codes = avdb.list_ltx_downloaded_numbers(ltx_keywords=kws)
                        self._avdb_ltx_cache_ts = now
                    except Exception as exc:
                        logger.warning(f"[CloudAdultStrm] 同步 AVdb LTX 下载记录失败（不影响正常整理）：{exc}")
            codes |= set(self._avdb_ltx_cache_codes)
        return codes

    def run_organize_task(self) -> Optional[dict]:
        if not self._enabled or not self._rules:
            return None
        dav = self._build_dav()
        if not dav:
            logger.warning("[CloudAdultStrm] Organize skipped: WebDAV URL not configured")
            return None
        if not self._organize_lock.acquire(blocking=False):
            logger.info("[CloudAdultStrm] Organize already running, skipping overlapping trigger")
            return None
        try:
            keep_toks = [x.strip() for x in self._extra_keep_tokens.replace("，", ",").split(",") if x.strip()]
            junk_kws = [x.strip() for x in self._extra_junk_keywords.replace("，", ",").split(",") if x.strip()]
            ltx_kws = parse_csv_tokens(self._ltx_search_keywords) or ["LTX"]
            ltx_codes = self._collect_ltx_tag_codes()
            org = CloudOrganizer(
                dav=dav,
                small_ad_mb=self._small_ad_mb,
                extra_keep_tokens=keep_toks,
                extra_junk_keywords=junk_kws,
                ltx_codes=ltx_codes,
                ltx_keywords=ltx_kws,
                logger_fn=lambda msg: logger.info(f"[CloudAdultStrm] {msg}"),
            )
            stats = OrganizeStats()
            for rule in self._rules:
                org.run_zone(rule, dry_run=self._organize_dry_run, stats=stats)

            summary = stats.to_dict()
            logger.info(f"[CloudAdultStrm] Organize done (dry={self._organize_dry_run}): {summary}")
            self._append_organize_audit(self._compact_organize_run_events(stats.events))
            self.save_data(
                "last_organize_summary",
                {
                    "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "dry_run": self._organize_dry_run,
                    **summary,
                },
            )

            # Notify only when meaningful activity / quarantine / error happened
            if stats.moved or stats.quarantined or stats.errors:
                title, text, blocks = self._format_organize_notify(stats, self._organize_dry_run)
                self._send_notify(title, text, blocks=blocks)
            return summary
        finally:
            self._organize_lock.release()

    @staticmethod
    def _short_zone_name(raw_zone: Any) -> str:
        s = str(raw_zone or "")
        return s.split(":", 1)[-1] if ":" in s else s

    @staticmethod
    def _format_health_issue_summary(z: dict) -> str:
        issues: List[str] = []
        missing_nfo = int(z.get("missing_nfo", 0) or 0)
        bad_xml = int(z.get("bad_xml", 0) or 0)
        missing_poster = int(z.get("missing_poster", 0) or 0)
        if missing_nfo > 0:
            issues.append(f"缺NFO {missing_nfo}")
        if bad_xml > 0:
            issues.append(f"坏XML {bad_xml}")
        if missing_poster > 0:
            issues.append(f"缺封面 {missing_poster}")
        return " / ".join(issues) if issues else "全部正常"

    @classmethod
    def _format_organize_notify(
        cls,
        stats: OrganizeStats,
        dry_run: bool,
    ) -> Tuple[str, str, List[Tuple[Optional[str], Optional[str]]]]:
        mode_tag = "（演练模式）" if dry_run else ""
        title = f"115成人STRM管家 · 云端整理{mode_tag}"
        dir_part = f"｜清空目录：{stats.cleaned_dirs}" if stats.cleaned_dirs else ""
        summary_1 = f"清洗转移：{stats.moved}｜清垃圾：{stats.deleted}{dir_part}｜撞名跳过：{stats.exists}"
        summary_2 = f"隔离待处理：{stats.quarantined}｜未识别：{stats.unparsed}｜报错：{stats.errors}"
        lines = [
            NOTIFY_DIVIDER,
            "📊 处理汇总",
            f"• {summary_1}",
            f"• {summary_2}",
        ]
        blocks: List[Tuple[Optional[str], Optional[str]]] = [
            ("📊 处理汇总", f"{summary_1}\n{summary_2}"),
        ]

        moved_events = [e for e in stats.events if e.get("action") in ("MOVE_OK", "DRY_MOVE")]
        if moved_events:
            sec_title = (
                f"🧪 演练拟入库文件（{len(moved_events)} 部）"
                if dry_run
                else f"📦 本次入库文件（{len(moved_events)} 部）"
            )
            moved_names = [
                PurePosixPath(e.get("dest") or e.get("src") or "").name
                for e in moved_events
                if (e.get("dest") or e.get("src"))
            ]
            shown = moved_names[:10]
            lines.extend([NOTIFY_DIVIDER, sec_title])
            body_lines = [f"• {name}" for name in shown]
            if len(moved_names) > 10:
                body_lines.append(f"… 等共 {len(moved_names)} 部")
            lines.extend(body_lines)
            blocks.append((sec_title, "\n".join(body_lines)))

        q_items = [
            e.get("src", "")
            for e in stats.events
            if e.get("action") in ("QUARANTINE", "UNPARSED") and e.get("src")
        ][:5]
        if q_items:
            lines.extend([NOTIFY_DIVIDER, "⚠️ 待人工确认"])
            q_lines = [f"• {p}" for p in q_items]
            lines.extend(q_lines)
            blocks.append(("⚠️ 待人工确认", "\n".join(q_lines)))

        return title, "\n".join(lines), blocks

    @classmethod
    def _format_health_notify(
        cls,
        report: dict,
    ) -> Tuple[str, str, List[Tuple[Optional[str], Optional[str]]]]:
        total_issues = int(report.get("total_issues", 0) or 0)
        title = (
            f"115成人STRM管家 · 健康巡检异常 ({total_issues} 项)"
            if total_issues > 0
            else "115成人STRM管家 · 健康巡检正常"
        )
        checked_at = report.get("checked_at", "-")
        indexed_links = report.get("indexed_links", 0)
        overview_1 = f"巡检时间：{checked_at}"
        overview_2 = f"硬链索引：{indexed_links} 部｜待处理异常：{total_issues} 项"

        zone_lines: List[str] = []
        zone_blocks: List[Tuple[Optional[str], Optional[str]]] = []
        for z in report.get("zones") or []:
            zone_label = cls._short_zone_name(z.get("zone", ""))
            status_text = cls._format_health_issue_summary(z)
            badge = f"⚠️ {status_text}" if status_text != "全部正常" else "✅ 全部正常"
            stat_text = (
                f"已入库 {z.get('lib_total', 0)} 部"
                f"（硬链 {z.get('inbox_total', 0)} / 漏刮 {z.get('inbox_unlinked', 0)}）"
                f"｜{badge}"
            )
            zone_lines.append(f"• {zone_label}：{stat_text}")
            zone_blocks.append((zone_label, stat_text))

        lines = [
            NOTIFY_DIVIDER,
            "🩺 巡检概览",
            f"• {overview_1}",
            f"• {overview_2}",
            NOTIFY_DIVIDER,
            "📂 各分区状态",
            *zone_lines,
        ]
        blocks: List[Tuple[Optional[str], Optional[str]]] = [
            ("🩺 巡检概览", f"{overview_1}\n{overview_2}"),
            ("📂 各分区状态", None),
            *zone_blocks,
        ]
        return title, "\n".join(lines), blocks

    @classmethod
    def _format_health_notify_text(cls, report: dict) -> str:
        return cls._format_health_notify(report)[1]

    @classmethod
    def _format_ltx_single_complete_notify(
        cls,
        code: str,
        ev: dict,
    ) -> Tuple[str, str, List[Tuple[Optional[str], Optional[str]]]]:
        title = f"115成人STRM管家 · 洗版完成（{code}）"
        actors = ev.get("actors") or "未知"
        rel = ev.get("release_date") or "未知"
        new_name = ev.get("new_name") or "-"
        cleaned = ev.get("cleaned") or ev.get("detail") or "老成品已由刮削器替换"
        lines = [
            NOTIFY_DIVIDER,
            "🎬 影片信息",
            f"• 番号：{code}",
            f"• 演员：{actors}",
            f"• 发行：{rel}",
            NOTIFY_DIVIDER,
            "✅ 洗版结果",
            f"• 新版入库：{new_name}",
            f"• 老版清理：{cleaned}",
        ]
        blocks: List[Tuple[Optional[str], Optional[str]]] = [
            ("🎬 影片信息", f"番号：{code}\n演员：{actors}\n发行：{rel}"),
            ("✅ 洗版结果", f"新版入库：{new_name}\n老版清理：{cleaned}"),
        ]
        return title, "\n".join(lines), blocks

    @classmethod
    def _format_ltx_report_notify(
        cls,
        report: Any,
        dry_run: bool,
        scheduled_followup: bool,
        delays: Tuple[float, ...],
    ) -> Tuple[str, str, List[Tuple[Optional[str], Optional[str]]]]:
        mode = "（演练模式）" if dry_run else ""
        title = f"115成人STRM管家 · LTX 破解洗版报告{mode}"
        events = list(getattr(report, "events", None) or [])
        push_statuses = ("DRY_SUBMIT",) if dry_run else ("SUBMITTED",)
        done_statuses = ("DRY_CLEANUP_OLD",) if dry_run else ("COMPLETED",)
        submitted_events = [e for e in events if e.get("status") in push_statuses]
        completed_events = [e for e in events if e.get("status") in done_statuses]
        failed_events = [e for e in events if e.get("status") == "FAILED"]

        pushed_count = int(report.dry_would_submit if dry_run else report.submitted)
        completed_count = int(report.dry_would_cleanup_old if dry_run else report.completed_replacements)
        push_label = "演练拟推" if dry_run else "本次推送"

        overview_items = [
            f"扫描片库：{report.scanned_movies} 部（JP）",
            f"命中待洗：{report.candidates_found} 部｜待复核：{report.review_items} 部",
            f"{push_label}：{pushed_count} 部｜异常：{report.errors} 条",
        ]
        lines = [NOTIFY_DIVIDER, "📊 本轮概览", *(f"• {x}" for x in overview_items)]
        blocks: List[Tuple[Optional[str], Optional[str]]] = [
            ("📊 本轮概览", "\n".join(overview_items)),
        ]

        if submitted_events or pushed_count > 0:
            item_cnt = len(submitted_events) if submitted_events else pushed_count
            sec_title = (
                f"🧪 演练拟推清单（{item_cnt} 部）"
                if dry_run
                else f"🚀 本次推送清单（{item_cnt} 部）"
            )
            lines.extend([NOTIFY_DIVIDER, sec_title])
            blocks.append((sec_title, None))
            if submitted_events:
                for idx, ev in enumerate(submitted_events, 1):
                    code = ev.get("code") or "-"
                    actors = ev.get("actors") or "未知"
                    rel = ev.get("release_date") or "未知"
                    up_lbl = ev.get("upgrade_label") or (
                        "老破解 → LTX" if ev.get("reason") == "old_crack" else "有码 → LTX"
                    )
                    lines.append(f"{idx}. {code}｜{actors}")
                    lines.append(f"   发行 {rel} · {up_lbl}")
                    blocks.append((f"{code} · {actors}", f"发行 {rel} ｜ {up_lbl}"))
            else:
                lines.append(f"• 本轮共推送 {pushed_count} 部（暂无明细）")
                blocks.append((f"{push_label} {pushed_count} 部", "暂无明细"))

        if completed_events or completed_count > 0:
            done_cnt = len(completed_events) if completed_events else completed_count
            comp_title = (
                f"🧪 演练拟清上批在途（{done_cnt} 部）"
                if dry_run
                else f"✅ 顺带结清上批在途（{done_cnt} 部）"
            )
            lines.extend([NOTIFY_DIVIDER, comp_title])
            blocks.append((comp_title, None))
            if completed_events:
                for ev in completed_events:
                    code = ev.get("code") or "-"
                    actors = ev.get("actors") or "未知"
                    rel = ev.get("release_date") or "未知"
                    cleaned = ev.get("cleaned") or ""
                    if dry_run or cleaned == "按配置保留老版不自动删除" or not cleaned:
                        result_line = ev.get("detail") or "新版已入库"
                    else:
                        result_line = f"新版已入库，已安全清理：{cleaned}"
                    lines.append(f"• {code}｜{actors}（发行 {rel}）")
                    lines.append(f"  {result_line}")
                    blocks.append((f"{code} · {actors}（发行 {rel}）", result_line))
            else:
                msg = f"共结清 {completed_count} 部历史在途任务"
                lines.append(f"• {msg}")
                blocks.append(("历史在途结清", msg))

        if failed_events:
            fail_title = f"⚠️ 异常明细（{len(failed_events)} 条）"
            lines.extend([NOTIFY_DIVIDER, fail_title])
            blocks.append((fail_title, None))
            for ev in failed_events:
                code = ev.get("code") or "-"
                detail = ev.get("detail") or "未知异常"
                lines.append(f"• {code}｜{detail}")
                blocks.append((code, detail))

        if scheduled_followup and delays:
            count = len(delays)
            max_mins = max(1, int(round(max(delays) / 60.0)))
            window_desc = (
                f"{max_mins // 60} 小时"
                if max_mins >= 60 and max_mins % 60 == 0
                else f"{max_mins} 分钟"
            )
            relay_body = f"下载完成后自动整理转移（{window_desc}内分 {count} 次轮询检测）"
            lines.extend([NOTIFY_DIVIDER, f"⏱️ 后续跟进：{relay_body}"])
            blocks.append(("⏱️ 后续跟进", relay_body))

        return title, "\n".join(lines), blocks

    def run_inspect_task(self) -> Optional[dict]:
        if not self._enabled or not self._rules or not self._index:
            return None
        ignore_kws = [x.strip() for x in self._inspect_ignore_keywords.replace("，", ",").split(",") if x.strip()]
        inspector = HealthInspector(index=self._index, ignore_keywords=ignore_kws)
        report = inspector.inspect(self._rules, refresh_index=True)
        self.save_data("last_health_report", report)
        logger.info(
            f"[CloudAdultStrm] Health check done: issues={report['total_issues']}, indexed={report['indexed_links']}"
        )

        if report["total_issues"] > 0 or not self._inspect_only_on_issue:
            title, text, blocks = self._format_health_notify(report)
            self._send_notify(title, text, blocks=blocks)
        return report

    # ------------------------------------------------------------------
    # Emby / Jellyfin Webhook Listener (Module 2)
    # ------------------------------------------------------------------
    @eventmanager.register(EventType.WebhookMessage)
    def on_webhook_message(self, event: Event) -> None:
        if not self._enabled or not self._delete_enabled or not self._deleter:
            return
        event_data: schemas.WebhookEventInfo = event.event_data
        event_type = str(getattr(event_data, "event", "") or "")
        if event_type not in ("library.deleted", "ItemDeleted"):
            return
        media_path = (getattr(event_data, "item_path", "") or "").replace("\\", "/")
        item_name = getattr(event_data, "item_name", "") or ""
        if not media_path:
            return
        self._deleter.handle_delete_event(media_path, item_name=item_name, async_run=True)

    # ------------------------------------------------------------------
    # MoviePilot Plugin Base Interface
    # ------------------------------------------------------------------
    def get_state(self) -> bool:
        return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def get_api(self) -> List[Dict[str, Any]]:
        return []

    def get_service(self) -> List[Dict[str, Any]]:
        services: List[Dict[str, Any]] = []
        if not self._enabled:
            return services
        if self._organize_enabled and self._organize_cron:
            services.append(
                {
                    "id": "CloudAdultStrm_organize",
                    "name": "115成人STRM · 云端清洗转移",
                    "trigger": CronTrigger.from_crontab(self._organize_cron),
                    "func": self.run_organize_task,
                    "kwargs": {},
                }
            )
        if self._inspect_enabled and self._inspect_cron:
            services.append(
                {
                    "id": "CloudAdultStrm_inspect",
                    "name": "115成人STRM · 健康巡检与索引刷新",
                    "trigger": CronTrigger.from_crontab(self._inspect_cron),
                    "func": self.run_inspect_task,
                    "kwargs": {},
                }
            )
        if self._ltx_enabled and self._ltx_cron:
            services.append(
                {
                    "id": "CloudAdultStrm_ltx",
                    "name": "115成人STRM · AVdb LTX 破解洗版",
                    "trigger": CronTrigger.from_crontab(self._ltx_cron),
                    "func": self.run_ltx_upgrade_task,
                    "kwargs": {},
                }
            )
        if self._cu_enabled and self._cu_cron:
            services.append(
                {
                    "id": "CloudAdultStrm_cloud_upgrade",
                    "name": "115成人STRM · 115网盘直接洗版",
                    "trigger": CronTrigger.from_crontab(self._cu_cron),
                    "func": self.run_cloud_upgrade_task,
                    "kwargs": {},
                }
            )
        return services

    def _has_pending_ltx_submissions(self) -> bool:
        """Return True if any LTX upgrade item is still waiting in SUBMITTED state."""
        if self._ltx_store is None:
            return True
        counts = self._ltx_store.summary_counts()
        return int(counts.get("SUBMITTED", 0) or 0) > 0

    def _schedule_post_ltx_organize(self, submitted_count: int, check_queue: bool = True) -> None:
        """Schedule adaptive-backoff cloud organize runs after LTX submissions.

        Runs at +2m / +10m / +30m / +60m / +120m (configurable via POST_LTX_ORGANIZE_DELAYS)
        and stops early as soon as all SUBMITTED items in ltx_upgrade.db have completed.
        """
        if submitted_count <= 0 or not self._organize_enabled:
            return
        if self._post_ltx_stop_event is not None:
            self._post_ltx_stop_event.set()
        stop_ev = threading.Event()
        self._post_ltx_stop_event = stop_ev
        delays = tuple(self.POST_LTX_ORGANIZE_DELAYS)

        def _worker() -> None:
            prev = 0.0
            for idx, total_sec in enumerate(delays, 1):
                wait_sec = max(0.0, float(total_sec) - prev)
                prev = float(total_sec)
                if stop_ev.wait(timeout=wait_sec):
                    return
                if not self._enabled or not self._organize_enabled:
                    return
                if check_queue and not self._has_pending_ltx_submissions():
                    logger.info(
                        f"[CloudAdultStrm] LTX 待入库队列已清零，提前结束第 {idx}/{len(delays)} 次及后续接力转移"
                    )
                    return
                logger.info(
                    f"[CloudAdultStrm] LTX 洗版推送后自动触发第 {idx}/{len(delays)} 次云端清洗转移"
                    f"（+{int(round(total_sec / 60.0))} 分钟）"
                )
                try:
                    self.run_organize_task()
                except Exception as exc:
                    logger.warning(f"[CloudAdultStrm] LTX 接力清洗转移异常：{exc}")

        threading.Thread(target=_worker, name="CloudAdultStrm-PostLtxOrganize", daemon=True).start()
        mins_desc = " / ".join(f"+{int(round(d / 60.0))}分钟" for d in delays)
        logger.info(
            f"[CloudAdultStrm] 已预约 LTX 智能退避接力转移（本次推送 {submitted_count} 部，档位 {mins_desc}，洗完自动提前收工）"
        )

    def run_ltx_upgrade_task(self) -> Optional[dict]:
        if not self._rules or not self._ltx_store or not self._index:
            return None
        avdb = self._build_avdb()
        if not avdb:
            logger.warning("[CloudAdultStrm] LTX 洗版跳过：未配置 AVdb 地址")
            return None
        if not self._ltx_lock.acquire(blocking=False):
            logger.info("[CloudAdultStrm] LTX 洗版任务已在运行，跳过本次并发触发")
            return None
        try:
            # Refresh hardlink index so old_inbox/old_cloud snapshots stay fresh
            self._index.rebuild(self._rules)
            emby_dates: Dict[str, int] = {}
            if self._ltx_emby_url and self._ltx_emby_api_key:
                try:
                    emby_dates = fetch_emby_dates_by_path(
                        self._ltx_emby_url, self._ltx_emby_api_key
                    )
                except Exception as exc:
                    logger.warning(f"[CloudAdultStrm] 读取 Emby 入库时间失败，将回退到 NFO/文件时间：{exc}")
            upgrader = LtxUpgrader(
                rules=self._rules,
                store=self._ltx_store,
                index=self._index,
                avdb=avdb,
                dav=self._build_dav(),
                dry_run=self._ltx_dry_run,
                upgrade_censored=self._ltx_upgrade_censored,
                upgrade_old_crack=self._ltx_upgrade_old_crack,
                cleanup_old_after_upgrade=self._ltx_cleanup_old,
                cutoff_date=self._ltx_cutoff_date,
                ltx_search_keywords=self._ltx_search_keywords,
                already_ltx_keywords=self._ltx_already_keywords,
                old_crack_keywords=self._ltx_old_crack_keywords,
                exclude_prefixes=self._ltx_exclude_prefixes,
                downloader=self._avdb_downloader,
                batch_limit=self._ltx_batch_limit,
                emby_dates=emby_dates,
                logger_fn=lambda msg: logger.info(f"[CloudAdultStrm] {msg}"),
            )
            report = upgrader.run()
            summary = {
                "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "dry_run": self._ltx_dry_run,
                **report.to_dict(),
            }
            self.save_data("last_ltx_summary", summary)
            scheduled_followup = False
            if not self._ltx_dry_run and report.submitted > 0 and self._organize_enabled:
                self._schedule_post_ltx_organize(report.submitted)
                scheduled_followup = True
            if (
                report.submitted
                or report.dry_would_submit
                or report.completed_replacements
                or report.dry_would_cleanup_old
                or report.errors
            ):
                title, text, blocks = self._format_ltx_report_notify(
                    report=report,
                    dry_run=self._ltx_dry_run,
                    scheduled_followup=scheduled_followup,
                    delays=self.POST_LTX_ORGANIZE_DELAYS,
                )
                self._send_notify(title, text, blocks=blocks)
            return summary
        except Exception as exc:
            logger.error(f"[CloudAdultStrm] LTX 洗版任务异常：{exc}")
            return {"error": str(exc)}
        finally:
            self._ltx_lock.release()

    # ------------------------------------------------------------------
    # Module 5 (v2.2.0): Direct 115 Cloud Upgrade (pure WebDAV)
    # ------------------------------------------------------------------
    def _cu_config_error(self) -> str:
        if not self._enabled:
            return "插件未启用"
        if not self._cu_enabled:
            return "独立云端洗版模块未启用（请先在「115 网盘直接洗版」页签开启）"
        if not self._webdav_url:
            return "未配置 CD2 WebDAV 地址"
        if not (self._cu_target_root and self._cu_temp_root and self._cu_backup_root):
            return "未完整配置目标 / 临时 / 备份目录"
        return ""

    def _build_cloud_upgrader(self, dry_run_override: Optional[bool] = None) -> Optional[CloudUpgrader]:
        if not self._webdav_url or self._cu_store is None:
            return None
        keep_toks = [x.strip() for x in self._extra_keep_tokens.replace("，", ",").split(",") if x.strip()]
        junk_kws = [x.strip() for x in self._extra_junk_keywords.replace("，", ",").split(",") if x.strip()]
        avdb = self._build_avdb() if self._cu_submit_candidates else None
        stop_event = self._cu_stop_event
        return CloudUpgrader(
            dav=self._build_dav(retries=self._cu_max_retries + 1),
            store=self._cu_store,
            target_root=self._cu_target_root,
            temp_root=self._cu_temp_root,
            backup_root=self._cu_backup_root,
            region=self._cu_region,
            recursive=self._cu_recursive,
            target_keywords=self._cu_target_keywords,
            old_crack_keywords=self._cu_old_crack_keywords,
            upgrade_censored=self._cu_upgrade_censored,
            upgrade_old_crack=self._cu_upgrade_old_crack,
            dry_run=self._cu_dry_run if dry_run_override is None else bool(dry_run_override),
            require_manual_confirm=self._cu_require_manual_confirm,
            max_per_run=self._cu_max_per_run,
            request_interval=self._cu_request_interval,
            task_timeout_sec=self._cu_task_timeout,
            breaker_threshold=self._cu_breaker_threshold,
            small_ad_mb=self._small_ad_mb,
            extra_junk_keywords=junk_kws,
            keep_tokens=keep_toks,
            avdb=avdb,
            downloader=self._avdb_downloader,
            submit_candidates=self._cu_submit_candidates,
            exclude_dirs=[self._cu_exclude_dirs] if self._cu_exclude_dirs else [],
            dav_root_prefix=self._cu_dav_root_prefix,
            cd2_root_prefix=self._cu_cd2_root_prefix,
            cd2_token_root=self._cu_cd2_token_root,
            rename_subtitles=self._cu_rename_subtitles,
            logger_fn=lambda msg: logger.info(f"[CloudAdultStrm] {msg}"),
            should_stop_fn=lambda: bool(stop_event and stop_event.is_set()),
        )

    @classmethod
    def _format_cu_notify(
        cls,
        kind: str,
        data: dict,
    ) -> Tuple[str, str, List[Tuple[Optional[str], Optional[str]]]]:
        mode_tag = "（演练模式）" if data.get("dry_run") else ""
        if kind == "test":
            ok = bool(data.get("ok"))
            title = "115网盘直接洗版 · WebDAV 连接测试" + ("通过" if ok else "失败")
            line = str(data.get("detail") or "")
        elif kind == "scan":
            title = f"115网盘直接洗版 · 扫描完成{mode_tag}"
            line = (
                f"视频 {data.get('video_files', 0)}｜已达标 {data.get('up_to_date', 0)}"
                f"｜待处理 {data.get('pending', 0)}｜就绪 {data.get('ready', 0)}"
                f"｜待确认 {data.get('needs_review', 0)}｜跳过 {data.get('skipped', 0)}"
                f"｜候选 {data.get('candidates_found', 0)}｜报错 {data.get('errors', 0)}"
            )
        elif kind == "execute":
            title = f"115网盘直接洗版 · 执行结果{mode_tag}"
            line = (
                f"完成 {data.get('completed', 0)}｜失败 {data.get('failed', 0)}"
                f"｜已回滚 {data.get('rolled_back', 0)}｜演练计划 {data.get('would_execute', 0)}"
                + ("｜已触发熔断暂停" if data.get("breaker_tripped") else "")
            )
        elif kind == "confirm":
            title = "115网盘直接洗版 · 人工确认"
            line = f"已确认 {data.get('confirmed', 0)} 个任务，等待执行"
        elif kind == "recover":
            title = "115网盘直接洗版 · 崩溃恢复检查"
            line = (
                f"处理中断任务 {data.get('recovered', 0)}｜确认完成 {data.get('completed', 0)}"
                f"｜已回滚 {data.get('rolled_back', 0)}｜待人工 {data.get('needs_review', 0)}"
                f"｜异常 {data.get('errors', 0)}"
            )
        elif kind == "restore":
            title = "115网盘直接洗版 · 恢复备份旧文件"
            line = str(data.get("detail") or "")
        elif kind == "pause":
            title = "115网盘直接洗版 · 任务状态"
            line = "任务已暂停，所有自动执行将被阻止（仍可只读扫描）" if data.get("paused") else "任务已恢复"
        elif kind == "error":
            title = "115网盘直接洗版 · 配置或路径错误"
            line = str(data.get("detail") or "")
        else:
            title = "115网盘直接洗版"
            line = str(data.get("detail") or "")
        text = "\n".join([NOTIFY_DIVIDER, line])
        return title, text, [(title.split(" · ", 1)[-1], line)]

    def _cu_prepare(self) -> Tuple[Optional[CloudUpgrader], str]:
        err = self._cu_config_error()
        if err:
            return None, err
        try:
            up = self._build_cloud_upgrader()
        except CloudPathPolicyError as exc:
            return None, f"目录边界校验失败：{exc}"
        if up is None:
            return None, "未配置 WebDAV 地址"
        return up, ""

    def run_cloud_upgrade_test_task(self) -> Optional[dict]:
        up, err = self._cu_prepare()
        if err:
            logger.warning(f"[CloudAdultStrm] {err}")
            self._send_notify(*self._format_cu_notify("error", {"detail": err}))
            return {"ok": False, "detail": err}
        try:
            res = up.test_connection()
        except Exception as exc:
            res = {"ok": False, "detail": str(exc)}
        self.save_data("last_cu_test_result", res)
        self._send_notify(*self._format_cu_notify("test", res))
        return res

    def run_cloud_upgrade_scan_task(self, dry_run_override: Optional[bool] = None) -> Optional[dict]:
        up, err = self._cu_prepare()
        if err:
            logger.warning(f"[CloudAdultStrm] {err}")
            self._send_notify(*self._format_cu_notify("error", {"detail": err}))
            return None
        if not self._cu_lock.acquire(blocking=False):
            logger.info("[CloudAdultStrm] 云端洗版任务正在运行，跳过并发触发")
            return None
        try:
            if dry_run_override is not None:
                up = self._build_cloud_upgrader(dry_run_override=dry_run_override)
            rep = up.scan()
            summary = {
                "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "dry_run": bool(up.dry_run),
                **rep.to_dict(),
            }
            self.save_data("last_cu_scan_summary", summary)
            logger.info(f"[CloudAdultStrm] 云端洗版扫描完成 (dry={up.dry_run}): {rep.to_dict()}")
            if rep.pending or rep.ready or rep.needs_review or rep.skipped or rep.errors:
                self._send_notify(*self._format_cu_notify("scan", summary))
            return summary
        except CloudPathPolicyError as exc:
            msg = f"目录边界校验失败：{exc}"
            logger.warning(f"[CloudAdultStrm] {msg}")
            self._send_notify(*self._format_cu_notify("error", {"detail": msg}))
            return None
        except Exception as exc:
            logger.error(f"[CloudAdultStrm] 云端洗版扫描异常：{exc}")
            self._send_notify(*self._format_cu_notify("error", {"detail": f"扫描异常：{exc}"}))
            return None
        finally:
            self._cu_lock.release()

    def run_cloud_upgrade_confirm_all(self) -> dict:
        if not self._cu_enabled or self._cu_store is None:
            return {"confirmed": 0}
        if not self._cu_lock.acquire(blocking=False):
            return {"confirmed": 0}
        try:
            n = self._cu_store.list_tasks(statuses=(ST_READY,), limit=1000)
            count = 0
            for row in n:
                if row.get("candidate_path"):
                    self._cu_store.update_task(
                        int(row["id"]), status=ST_CONFIRMED, detail="已人工确认，等待执行"
                    )
                    count += 1
            data = {"confirmed": count}
            self.save_data("last_cu_confirm_summary", data)
            if count:
                self._send_notify(*self._format_cu_notify("confirm", data))
            return data
        finally:
            self._cu_lock.release()

    def run_cloud_upgrade_execute_task(self, force_recover: bool = False) -> Optional[dict]:
        up, err = self._cu_prepare()
        if err:
            logger.warning(f"[CloudAdultStrm] {err}")
            self._send_notify(*self._format_cu_notify("error", {"detail": err}))
            return None
        if not self._cu_lock.acquire(blocking=False):
            logger.info("[CloudAdultStrm] 云端洗版任务正在运行，跳过并发触发")
            return None
        try:
            summary = up.execute(force=force_recover)
            summary["time"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            summary["dry_run"] = bool(up.dry_run)
            self.save_data("last_cu_execute_summary", summary)
            logger.info(f"[CloudAdultStrm] 云端洗版执行完成: {summary}")
            if (
                summary.get("completed")
                or summary.get("failed")
                or summary.get("rolled_back")
                or summary.get("would_execute")
                or summary.get("breaker_tripped")
                or summary.get("paused")
            ):
                if summary.get("paused") and not summary.get("completed"):
                    self._send_notify(
                        *self._format_cu_notify("pause", {"paused": True, "dry_run": bool(up.dry_run)})
                    )
                else:
                    self._send_notify(*self._format_cu_notify("execute", summary))
            return summary
        except Exception as exc:
            logger.error(f"[CloudAdultStrm] 云端洗版执行异常：{exc}")
            self._send_notify(*self._format_cu_notify("error", {"detail": f"执行异常：{exc}"}))
            return {"error": str(exc)}
        finally:
            self._cu_lock.release()

    def run_cloud_upgrade_recover_task(self) -> Optional[dict]:
        up, err = self._cu_prepare()
        if err:
            logger.warning(f"[CloudAdultStrm] {err}")
            return None
        if not self._cu_lock.acquire(blocking=False):
            return None
        try:
            out = up.recover_interrupted(force=True)
            self.save_data("last_cu_recover_summary", out)
            logger.info(f"[CloudAdultStrm] 云端洗版恢复检查: {out}")
            self._send_notify(*self._format_cu_notify("recover", out))
            return out
        except Exception as exc:
            logger.error(f"[CloudAdultStrm] 云端洗版恢复检查异常：{exc}")
            return {"error": str(exc)}
        finally:
            self._cu_lock.release()

    def run_cloud_upgrade_pause(self, paused: bool) -> dict:
        if self._cu_store is None:
            return {"paused": False}
        self._cu_store.set_paused(bool(paused))
        data = {"paused": bool(paused)}
        logger.info(f"[CloudAdultStrm] 云端洗版暂停状态={paused}")
        self._send_notify(*self._format_cu_notify("pause", data))
        return data

    def run_cloud_upgrade_restore_task(self, task_id: str) -> Optional[dict]:
        raw = str(task_id or "").strip()
        if not raw.isdigit():
            msg = "请填写要恢复的任务 ID（看板中的任务 #ID）"
            self._send_notify(*self._format_cu_notify("error", {"detail": msg}))
            return {"ok": False, "detail": msg}
        up, err = self._cu_prepare()
        if err:
            logger.warning(f"[CloudAdultStrm] {err}")
            self._send_notify(*self._format_cu_notify("error", {"detail": err}))
            return {"ok": False, "detail": err}
        if not self._cu_lock.acquire(blocking=False):
            return {"ok": False, "detail": "云端洗版任务正在运行"}
        try:
            res = up.restore_backup(int(raw))
            self.save_data("last_cu_restore_result", {"task_id": int(raw), **res})
            self._send_notify(*self._format_cu_notify("restore", res))
            return res
        except Exception as exc:
            res = {"ok": False, "detail": f"恢复异常：{exc}"}
            self.save_data("last_cu_restore_result", {"task_id": int(raw), **res})
            self._send_notify(*self._format_cu_notify("restore", res))
            return res
        finally:
            self._cu_lock.release()

    def run_cloud_upgrade_task(self) -> Optional[dict]:
        """Scheduled entrypoint: scan then execute (respecting pause), under one lock."""
        up, err = self._cu_prepare()
        if err:
            logger.warning(f"[CloudAdultStrm] {err}")
            return None
        if not self._cu_lock.acquire(blocking=False):
            logger.info("[CloudAdultStrm] 云端洗版任务正在运行，跳过定时触发")
            return None
        try:
            rep = up.scan()
            scan_summary = {
                "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "dry_run": bool(up.dry_run),
                **rep.to_dict(),
            }
            self.save_data("last_cu_scan_summary", scan_summary)
            if rep.pending or rep.ready or rep.needs_review or rep.skipped or rep.errors:
                self._send_notify(*self._format_cu_notify("scan", scan_summary))
            exec_summary: dict = {}
            if not self._cu_store.is_paused():
                exec_summary = up.execute()
                exec_summary["time"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                exec_summary["dry_run"] = bool(up.dry_run)
                self.save_data("last_cu_execute_summary", exec_summary)
                if (
                    exec_summary.get("completed")
                    or exec_summary.get("failed")
                    or exec_summary.get("rolled_back")
                    or exec_summary.get("would_execute")
                    or exec_summary.get("breaker_tripped")
                ):
                    self._send_notify(*self._format_cu_notify("execute", exec_summary))
            return {"scan": scan_summary, "execute": exec_summary}
        except CloudPathPolicyError as exc:
            msg = f"目录边界校验失败：{exc}"
            logger.warning(f"[CloudAdultStrm] {msg}")
            self._send_notify(*self._format_cu_notify("error", {"detail": msg}))
            return None
        except Exception as exc:
            logger.error(f"[CloudAdultStrm] 云端洗版定时任务异常：{exc}")
            self._send_notify(*self._format_cu_notify("error", {"detail": f"定时任务异常：{exc}"}))
            return None
        finally:
            self._cu_lock.release()

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        zone_presets = ["JP", "EN", "CN", "KR", "VR"]
        notify_channel_items = [
            {"title": "跟随 MP 全局设置", "value": ""},
            {"title": "企业微信 (Wechat)", "value": "Wechat"},
            {"title": "飞书 (Feishu)", "value": "Feishu"},
            {"title": "Telegram", "value": "Telegram"},
            {"title": "钉钉 (DingTalk)", "value": "DingTalk"},
            {"title": "Slack", "value": "Slack"},
            {"title": "Discord", "value": "Discord"},
            {"title": "SynologyChat", "value": "SynologyChat"},
            {"title": "VoceChat", "value": "VoceChat"},
            {"title": "网页推送 (WebPush)", "value": "WebPush"},
        ]
        notify_mtype_items = [
            {"title": "插件 (Plugin)", "value": "Plugin"},
            {"title": "整理入库 (Organize)", "value": "Organize"},
            {"title": "媒体服务器 (MediaServer)", "value": "MediaServer"},
            {"title": "资源下载 (Download)", "value": "Download"},
            {"title": "手动处理 (Manual)", "value": "Manual"},
            {"title": "其它 (Other)", "value": "Other"},
        ]
        advanced_placeholder = (
            "# 仅在各分区不在同一根目录下时使用，普通用户留空即可\n"
            "# 格式：云端下载目录|云端待刮削目录|本地待刮削目录|本地成品库目录|Emby目录前缀|区域(JP/EN/CN/GENERIC)"
        )
        active_zones_text = (
            f"当前已生效 {len(self._rules)} 个分区："
            + "、".join(r.name.split(":", 1)[-1] for r in self._rules)
            if self._rules
            else "请填写下方 5 个根目录并选择需要管理的分区（如 JP、EN、CN），保存后自动生成各分区映射。"
        )
        return [
            {
                "component": "VForm",
                "content": [
                    # 顶部全局开关栏（清爽 2 列，一次性手动触发收纳至各自功能页签内）
                    {
                        "component": "VRow",
                        "content": [
                            {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [{"component": "VSwitch", "props": {"model": "enabled", "label": "启用插件"}}]},
                            {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [{"component": "VSwitch", "props": {"model": "notify", "label": "发送消息通知"}}]},
                        ],
                    },
                    {
                        "component": "VRow",
                        "props": {"class": "mt-0 mb-1"},
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "notify_channel",
                                            "label": "指定推送渠道（可选）",
                                            "items": notify_channel_items,
                                            "density": "compact",
                                            "hint": "留空跟随 MP 全局设置；指定后仅向该渠道发送本插件通知，不影响其他插件",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "notify_mtype",
                                            "label": "通知消息类型",
                                            "items": notify_mtype_items,
                                            "density": "compact",
                                            "hint": "需在目标渠道的 MP 通知开关中勾选对应类型（如企微勾了「整理入库」则选 Organize）",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    # 通俗功能分页签
                    {
                        "component": "VTabs",
                        "props": {"model": "_tabs", "color": "primary", "grow": True},
                        "content": [
                            {"component": "VTab", "props": {"value": "base", "class": "text-none"}, "text": "连接与目录"},
                            {"component": "VTab", "props": {"value": "organize", "class": "text-none"}, "text": "云端清洗转移"},
                            {"component": "VTab", "props": {"value": "delete", "class": "text-none"}, "text": "Emby 删片清 115"},
                            {"component": "VTab", "props": {"value": "inspect", "class": "text-none"}, "text": "媒体库健康巡检"},
                            {"component": "VTab", "props": {"value": "ltx", "class": "text-none"}, "text": "LTX 破解洗版"},
                            {"component": "VTab", "props": {"value": "cloud_upgrade", "class": "text-none"}, "text": "115 网盘直接洗版"},
                        ],
                    },
                    {"component": "VDivider", "props": {"class": "mb-2"}},
                    {
                        "component": "VWindow",
                        "props": {"model": "_tabs", "style": "overflow: visible;"},
                        "content": [
                            # ── Tab 1: 连接与目录 ──
                            {
                                "component": "VWindowItem",
                                "props": {"value": "base", "class": "pt-4 px-1"},
                                "content": [
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-0"},
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [{"component": "VTextField", "props": {"model": "webdav_url", "label": "CD2 WebDAV 地址", "placeholder": "http://192.168.1.100:19798/dav", "hint": "CloudDrive2 的 WebDAV 地址，用于免 FUSE 云端改名与删片", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "webdav_user", "label": "WebDAV 账号"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "webdav_pass", "label": "WebDAV 密码", "type": "password"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-2"},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12},
                                                "content": [
                                                    {
                                                        "component": "VCombobox",
                                                        "props": {
                                                            "model": "zones",
                                                            "label": "管理的分区子目录（下拉勾选，或直接输入名称按回车新增）",
                                                            "items": zone_presets,
                                                            "multiple": True,
                                                            "chips": True,
                                                            "closable-chips": True,
                                                            "clearable": True,
                                                            "placeholder": "预设：JP / EN / CN / KR / VR；也可直接输入自定义子目录名按回车添加",
                                                            "hint": "JP/EN/CN 自动启用对应清洗规则，其余自定义目录（如 FC2、VR、动漫）自动走通用安全清洗；保存后自动拼到下方 5 个根目录末尾",
                                                            "persistent-hint": True,
                                                        },
                                                    }
                                                ],
                                            }
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-1"},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 6},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "cloud_staging_root",
                                                            "label": "① 115 云端下载目录",
                                                            "placeholder": "/115open/云下载/adult",
                                                            "hint": "AVdb / 115 刚下完、带广告杂文件的原始目录",
                                                            "persistent-hint": True,
                                                        },
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 6},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "cloud_inbox_root",
                                                            "label": "② 115 云端待刮削目录",
                                                            "placeholder": "/115open/media/adult/inbox",
                                                            "hint": "洗完广告改好名后，供 OneStrm 生成 STRM 的云端目录",
                                                            "persistent-hint": True,
                                                        },
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-1"},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 6},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "local_inbox_root",
                                                            "label": "③ 本地待刮削 STRM 目录（MP视角）",
                                                            "placeholder": "/strm/adult/inbox",
                                                            "hint": "OneStrm 生成的原版 STRM 根目录（供刮削器硬链读取）",
                                                            "persistent-hint": True,
                                                        },
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 6},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "local_library_root",
                                                            "label": "④ 本地成品媒体库目录（MP视角）",
                                                            "placeholder": "/strm/adult",
                                                            "hint": "NGi / 刮削器硬链输出后的最终成品库根目录",
                                                            "persistent-hint": True,
                                                        },
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-1"},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 6},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "media_server_root",
                                                            "label": "⑤ Emby / Jellyfin 媒体库目录（可选）",
                                                            "placeholder": "/115media/adult",
                                                            "hint": "Emby 容器里看到的成品库根目录；与 MP 路径一致则留空",
                                                            "persistent-hint": True,
                                                        },
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 6},
                                                "content": [
                                                    {
                                                        "component": "VAlert",
                                                        "props": {
                                                            "type": "success" if self._rules else "info",
                                                            "variant": "tonal",
                                                            "density": "compact",
                                                            "text": active_zones_text,
                                                        },
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-2"},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12},
                                                "content": [
                                                    {
                                                        "component": "VExpansionPanels",
                                                        "props": {"variant": "accordion"},
                                                        "content": [
                                                            {
                                                                "component": "VExpansionPanel",
                                                                "content": [
                                                                    {"component": "VExpansionPanelTitle", "text": "高级：额外自定义异构路径映射（普通用户无需展开）"},
                                                                    {
                                                                        "component": "VExpansionPanelText",
                                                                        "content": [
                                                                            {
                                                                                "component": "VTextarea",
                                                                                "props": {
                                                                                    "model": "zone_rules",
                                                                                    "label": "自定义映射规则（每行一条，支持 # 注释）",
                                                                                    "rows": 3,
                                                                                    "placeholder": advanced_placeholder,
                                                                                },
                                                                            }
                                                                        ],
                                                                    },
                                                                ],
                                                            }
                                                        ],
                                                    }
                                                ],
                                            }
                                        ],
                                    },
                                ],
                            },
                            # ── Tab 2: 云端清洗转移 ──
                            {
                                "component": "VWindowItem",
                                "props": {"value": "organize", "class": "pt-4 px-1"},
                                "content": [
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-0"},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12},
                                                "content": [
                                                    {
                                                        "component": "VAlert",
                                                        "props": {
                                                            "type": "info",
                                                            "variant": "tonal",
                                                            "density": "compact",
                                                            "text": "自动扫描 115 云端下载目录：提纯番号/片名、清理广告杂文件，通过 WebDAV 云端秒移进待刮削目录，并自动清理搬空后的空壳子目录（全程不挂 FUSE、绝不删分区根目录或非空目录）。",
                                                        },
                                                    }
                                                ],
                                            }
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "organize_enabled", "label": "开启定时云端清洗转移"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "organize_dry_run", "label": "演练模式（只出报告，不真搬删）"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "run_organize_now", "label": "立即运行一次"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VCronField", "props": {"model": "organize_cron", "label": "清洗转移周期", "placeholder": "0 */4 * * *"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VTextField", "props": {"model": "small_ad_mb", "label": "日区小广告过滤阈值 (MB)", "type": "number", "hint": "JP 区带广告关键词且小于此体积的视频视为广告清理", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VTextField", "props": {"model": "extra_keep_tokens", "label": "额外保留的文件名标签", "placeholder": "如：60FPS,VR（逗号分隔）", "hint": "改名提纯时除 UC/LTX/4K 外额外保留的标签", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VTextField", "props": {"model": "extra_junk_keywords", "label": "屏蔽的广告关键词（逗号分隔）", "placeholder": "已内置常见AVdb广告词，可自由增删", "hint": "仅清理杂文件及 <200MB 小广告视频，绝不误删大体积正片", "persistent-hint": True}}]},
                                        ],
                                    },
                                ],
                            },
                            # ── Tab 3: Emby删片清115 ──
                            {
                                "component": "VWindowItem",
                                "props": {"value": "delete", "class": "pt-4 px-1"},
                                "content": [
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-0"},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12},
                                                "content": [
                                                    {
                                                        "component": "VAlert",
                                                        "props": {
                                                            "type": "warning",
                                                            "variant": "tonal",
                                                            "density": "compact",
                                                            "text": "在 Emby / Jellyfin 看完片直接点删除后，自动精准删除对应的 115 源文件与本地硬链 STRM。内置 4 重防误删护栏：路径白名单 + 冷却洗版避让 + 硬链数=1 校验 + 批量删除自动熔断。",
                                                        },
                                                    }
                                                ],
                                            }
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [{"component": "VSwitch", "props": {"model": "delete_enabled", "label": "开启 Emby 删片联动清 115"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [{"component": "VSwitch", "props": {"model": "delete_dry_run", "label": "演练模式（只推送命中记录，不真删云端）"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "delete_cooldown", "label": "删前冷却等待 (秒)", "type": "number", "hint": "给刮削器洗版/重命名留出缓冲", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "wash_guard_seconds", "label": "洗版保护窗口 (秒)", "type": "number", "hint": "检测到近期洗版回收则自动跳过", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "breaker_window", "label": "批量熔断统计窗口 (秒)", "type": "number", "hint": "该时间内删除数超上限即熔断", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "breaker_max", "label": "单窗口最多允许删片 (部)", "type": "number", "hint": "防止误删整个资料库波及网盘", "persistent-hint": True}}]},
                                        ],
                                    },
                                ],
                            },
                            # ── Tab 4: 媒体库健康巡检 ──
                            {
                                "component": "VWindowItem",
                                "props": {"value": "inspect", "class": "pt-4 px-1"},
                                "content": [
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-0"},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12},
                                                "content": [
                                                    {
                                                        "component": "VAlert",
                                                        "props": {
                                                            "type": "info",
                                                            "variant": "tonal",
                                                            "density": "compact",
                                                            "text": "定时只读核对「原始 STRM ↔ 成品库硬链 ↔ NFO / 封面图」三端是否完整，同时刷新本地 Inode 硬链索引库（供 Emby 删片时毫秒反查 115 源文件）。",
                                                        },
                                                    }
                                                ],
                                            }
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "inspect_enabled", "label": "开启定时健康巡检"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "inspect_only_on_issue", "label": "仅发现异常时发送通知"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "run_inspect_now", "label": "立即巡检一次"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VCronField", "props": {"model": "inspect_cron", "label": "巡检执行周期", "placeholder": "0 15 * * *"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12}, "content": [{"component": "VTextField", "props": {"model": "inspect_ignore_keywords", "label": "巡检忽略关键词（逗号分隔）", "placeholder": "behind the scenes,-cd2,-cd3", "hint": "花絮或分盘文件不计入缺 NFO 异常", "persistent-hint": True}}]},
                                        ],
                                    },
                                ],
                            },
                            # ── Tab 5: LTX 破解洗版（AVdb 联动） ──
                            {
                                "component": "VWindowItem",
                                "props": {"value": "ltx", "class": "pt-4 px-1"},
                                "content": [
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-0"},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12},
                                                "content": [
                                                    {
                                                        "component": "VAlert",
                                                        "props": {
                                                            "type": "info",
                                                            "variant": "tonal",
                                                            "density": "compact",
                                                            "text": "联动 AVdb 自动扫描 JP 成品库中的有码老片与早期老破解片，按批次推送 LTX 新破解版下载并在 +2/+10/+30/+60/+120 分钟智能退避接力清洗转移（全部洗完自动收工）；新版入库后秒级验收并清理老版（先立后破）。",
                                                        },
                                                    }
                                                ],
                                            }
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "ltx_enabled", "label": "开启定时 LTX 洗版"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "ltx_dry_run", "label": "演练模式（不真推不真删）"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "run_ltx_now", "label": "立即洗版一次"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VCronField", "props": {"model": "ltx_cron", "label": "洗版扫描周期", "placeholder": "30 15 * * *"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VTextField", "props": {"model": "avdb_url", "label": "AVdb 服务地址", "placeholder": "http://192.168.1.100:8000", "hint": "仅联动 AVdb 查询 LTX 源与推送下载", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "avdb_user", "label": "AVdb 账号"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "avdb_pass", "label": "AVdb 密码", "type": "password"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 2}, "content": [{"component": "VTextField", "props": {"model": "avdb_downloader", "label": "AVdb 下载器名", "placeholder": "clouddrive"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VSwitch", "props": {"model": "ltx_upgrade_censored", "label": "升级有码未破解老片"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VSwitch", "props": {"model": "ltx_upgrade_old_crack", "label": "升级老旧破解片（按入库分界线）"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VSwitch", "props": {"model": "ltx_cleanup_old", "label": "新版入库后自动清理老版（先立后破）"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VTextField", "props": {"model": "ltx_cutoff_date", "label": "老破解入库时间分界线", "placeholder": "2026-11-03", "hint": "早于该日期入库的老破解片才升级 LTX，留空则不限日期", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VTextField", "props": {"model": "ltx_batch_limit", "label": "单次最多推送部数", "type": "number", "hint": "防止一次性推送过多触发 115 离线限流", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VTextField", "props": {"model": "ltx_exclude_prefixes", "label": "排除番号前缀（逗号分隔）", "placeholder": "REBD,OAE,OFJE,IDBD", "hint": "写真/合集等无需洗版的番号前缀", "persistent-hint": True}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VTextField", "props": {"model": "ltx_search_keywords", "label": "AVdb LTX 资源识别关键词", "placeholder": "LTX", "hint": "全站按标题关键词识别 LTX（覆盖 LTX 栏目、色花堂、x1080x），转移时自动补 -LTX", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "ltx_already_keywords", "label": "已是 LTX 新版免升级词", "placeholder": "LTX,LTX破解", "hint": "成品库文件名命中则跳过", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 5}, "content": [{"component": "VTextField", "props": {"model": "ltx_old_crack_keywords", "label": "老破解识别关键词（逗号分隔）", "placeholder": "-U,-UC,-URC,-UCR,破解,无码,无码破解,UNCENSORED,LEAK", "hint": "带这些词的归为老破解（受入库时间分界控制）；都不带的归为有码未破解", "persistent-hint": True}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [{"component": "VTextField", "props": {"model": "ltx_emby_url", "label": "Emby 地址（可选，用于精确读入库时间）", "placeholder": "http://192.168.1.100:8096", "hint": "留空则自动读取 NFO <dateadded> 或 STRM 修改时间", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [{"component": "VTextField", "props": {"model": "ltx_emby_api_key", "label": "Emby API Key（可选）", "type": "password"}}]},
                                        ],
                                    },
                                ],
                            },
                            # ── Tab 6: 115 网盘直接洗版（纯云端，不依赖 STRM/NFO/Emby） ──
                            {
                                "component": "VWindowItem",
                                "props": {"value": "cloud_upgrade", "class": "pt-4 px-1"},
                                "content": [
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-0"},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12},
                                                "content": [
                                                    {
                                                        "component": "VAlert",
                                                        "props": {
                                                            "type": "info",
                                                            "variant": "tonal",
                                                            "density": "compact",
                                                            "text": "独立纯云端洗版：直接扫描 115 网盘真实视频文件，不依赖 STRM / NFO / 刮削器 / Emby / 本地硬链索引。默认关闭且默认演练模式；旧文件只移入备份目录、绝不删除；所有移动禁止覆盖（Overwrite:F）；不会删除任何目录。",
                                                        },
                                                    }
                                                ],
                                            }
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-1"},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12},
                                                "content": [
                                                    {
                                                        "component": "VAlert",
                                                        "props": {
                                                            "type": "info",
                                                            "variant": "tonal",
                                                            "density": "compact",
                                                            "text": "路径格式说明：目标 / 临时 / 备份目录均填写 CD2 WebDAV 相对路径。若 CD2 WebDAV 根已映射到 /115open，目录请填 /云下载/电视剧/分类目录（不要再加 /115open 或 /dav）；若填了完整 /115open/... 插件会自动去除重复前缀。提交 AVdb 下载时，插件会按「CD2 原生路径前缀」把 WebDAV 相对路径转换为 CD2 原生保存路径（如 /云下载/云端洗版临时目录 → /115open/云下载/云端洗版临时目录），不会重复拼接 /115open 或 /dav。若你的 CD2 WebDAV 根就是网盘根目录 /，请把两个前缀都留空。若 CloudDrive2 的 AVDB API Token 设置了 root_dir（例如 /115open/云下载/电视剧），请把该 root_dir 填到「CD2 API Token 根目录」，插件会自动把 AVdb 保存路径转换为相对该根目录的路径（如 /洗板/云端洗版临时目录），避免 CD2 再拼接 root_dir 导致重复目录。",
                                                        },
                                                    }
                                                ],
                                            }
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-1"},
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "cu_enabled", "label": "启用独立云端洗版（默认关闭）"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "cu_dry_run", "label": "演练模式（只读扫描与计划，不真搬）"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "run_cu_test_now", "label": "测试 WebDAV 连接"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "run_cu_scan_now", "label": "立即扫描一次"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-1"},
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VTextField", "props": {"model": "cu_target_root", "label": "115 网盘目标媒体目录（WebDAV 相对路径）", "placeholder": "/云下载/电视剧/示例目录", "hint": "要洗版的真实视频所在目录（禁止网盘根目录；支持中文/空格/URL 编码路径；不要重复加 /115open 或 /dav）", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VTextField", "props": {"model": "cu_temp_root", "label": "云端临时接收目录（WebDAV 相对路径）", "placeholder": "/云下载/云端洗版临时目录", "hint": "新版本候选文件先落在这里，不得与目标目录互相包含；AVdb 保存路径会自动转换", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VTextField", "props": {"model": "cu_backup_root", "label": "旧文件备份 / 隔离目录（WebDAV 相对路径）", "placeholder": "/云下载/云端洗版备份", "hint": "旧文件按原相对父目录备份到此处，不直接删除；不得与目标目录互相包含", "persistent-hint": True}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-1"},
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "cu_dav_root_prefix", "label": "CD2 WebDAV 根路径前缀（默认 /115open）", "placeholder": "/115open", "hint": "WebDAV 根映射到的网盘目录前缀；填 /115open/... 或 /云下载/... 都会自动归一为 WebDAV 相对路径，避免重复 /115open；WebDAV 根为 / 时留空", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "cu_cd2_root_prefix", "label": "CD2 原生路径前缀", "placeholder": "/115open", "hint": "把 WebDAV 相对路径转换为 CD2 原生保存路径时补上的前缀；默认 /115open，不会重复拼接", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "cu_cd2_token_root", "label": "CD2 API Token 根目录（可选）", "placeholder": "/115open/云下载/电视剧", "hint": "CloudDrive2 中 AVDB API Token 若设置了 root_dir，请填这里；插件会把 AVdb save_path 转为相对该根目录的路径，避免保存到重复嵌套目录；留空则直接使用完整 CD2 路径", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "cu_rename_subtitles", "label": "替换后安全重命名明确关联的外挂字幕"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-1"},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12},
                                                "content": [
                                                    {
                                                        "component": "VTextarea",
                                                        "props": {
                                                            "model": "cu_exclude_dirs",
                                                            "label": "独立排除扫描目录（每行或逗号一条，可留空）",
                                                            "placeholder": "日本-1080/日本-LTX",
                                                            "hint": "跳过整个目录及其全部后代（不扫描、不处理）：支持绝对 WebDAV 路径、相对目标目录路径，或「目标目录名/子目录」写法；支持中文、空格、特殊字符和 URL 编码路径。内置默认已排除 trailers / backdrops / extrafanart / 花絮 / 预告片等资源目录、临时目录与备份目录。",
                                                            "rows": 2,
                                                            "auto-grow": True,
                                                            "persistent-hint": True,
                                                        },
                                                    }
                                                ],
                                            }
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-1"},
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "cu_recursive", "label": "多层级递归扫描（保留原目录结构）"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "cu_upgrade_censored", "label": "允许替换未破解旧版"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "cu_upgrade_old_crack", "label": "允许替换老破解旧版"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "cu_require_manual_confirm", "label": "需人工确认后才执行替换"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-1"},
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 2}, "content": [{"component": "VSelect", "props": {"model": "cu_region", "label": "番号解析区域（仅解析规则，不是网盘分区）", "items": ["JP", "CN", "EN", "GENERIC"], "density": "compact"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VTextField", "props": {"model": "cu_target_keywords", "label": "目标版本匹配关键词（逗号分隔）", "placeholder": "LTX,LTX破解", "hint": "文件名命中这些词视为已达标或候选新版本；新版统一命名为 番号-LTX.ext 或 番号-LTX-C.ext", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VTextField", "props": {"model": "cu_old_crack_keywords", "label": "老破解识别关键词（逗号分隔）", "placeholder": "-U,-UC,-URC,-UCR,破解,无码,无码破解,UNCENSORED,LEAK", "hint": "以 - 开头的词按独立分隔符匹配，避免误伤", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 2}, "content": [{"component": "VSwitch", "props": {"model": "cu_submit_candidates", "label": "缺失候选时通过 AVdb 自动提交下载"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-1"},
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "run_cu_dry_report_now", "label": "生成演练报告（强制只读）"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "run_cu_confirm_all_now", "label": "确认所有待确认任务"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "run_cu_execute_now", "label": "执行已确认任务"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VCronField", "props": {"model": "cu_cron", "label": "定时扫描 Cron（需启用模块）", "placeholder": "0 4 * * *"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-1"},
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 2}, "content": [{"component": "VTextField", "props": {"model": "cu_max_per_run", "label": "单次最大处理数量", "type": "number"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 2}, "content": [{"component": "VTextField", "props": {"model": "cu_max_concurrency", "label": "最大并发数", "type": "number", "hint": "当前 v1 顺序执行以保安全，并发上限实际为 1", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "cu_request_interval", "label": "请求间隔 (秒)", "type": "number", "hint": "每个云端移动/删除操作之间的等待，降低 115 风控", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "cu_max_retries", "label": "WebDAV 最大重试次数", "type": "number"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 2}, "content": [{"component": "VTextField", "props": {"model": "cu_breaker_threshold", "label": "连续异常熔断阈值", "type": "number", "hint": "达到即暂停所有自动执行", "persistent-hint": True}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-1"},
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "cu_task_timeout", "label": "任务超时时间 (秒)", "type": "number", "hint": "超过此时间仍未结束的 EXECUTING 任务会在恢复时重新核验", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSelect", "props": {"model": "cu_dashboard_status", "label": "看板任务状态筛选", "items": [{"title": "全部", "value": ""}, {"title": "待处理 PENDING", "value": "PENDING"}, {"title": "就绪 READY", "value": "READY"}, {"title": "已确认 CONFIRMED", "value": "CONFIRMED"}, {"title": "待人工确认 NEEDS_REVIEW", "value": "NEEDS_REVIEW"}, {"title": "处理中 EXECUTING", "value": "EXECUTING"}, {"title": "成功 COMPLETED", "value": "COMPLETED"}, {"title": "跳过 SKIP", "value": "SKIP"}, {"title": "失败 FAILED", "value": "FAILED"}, {"title": "已回滚 ROLLED_BACK", "value": "ROLLED_BACK"}, {"title": "回滚失败 ROLLBACK_FAILED", "value": "ROLLBACK_FAILED"}, {"title": "已达标 UP_TO_DATE", "value": "UP_TO_DATE"}, {"title": "已恢复 RESTORED", "value": "RESTORED"}], "density": "compact"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "run_cu_pause_now", "label": "暂停任务"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "run_cu_resume_now", "label": "恢复任务"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-1"},
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "run_cu_recover_now", "label": "重启恢复检查（重新核验云端状态）"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VTextField", "props": {"model": "cu_restore_task_id", "label": "要恢复备份的任务 ID", "placeholder": "看板中的任务 #ID", "hint": "仅用于「恢复已备份的旧文件」", "persistent-hint": True}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "run_cu_restore_now", "label": "恢复已备份的旧文件"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-2"},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12},
                                                "content": [
                                                    {
                                                        "component": "VAlert",
                                                        "props": {
                                                            "type": "warning",
                                                            "variant": "tonal",
                                                            "density": "compact",
                                                            "text": "安全限制：当前版本只支持旧文件移入备份目录（不提供永久删除）；同标识符多文件、多分段视频、候选不唯一、无法解析标识符、文件名与父目录标识冲突、疑似广告文件一律跳过或进入人工确认并记录原因；新版统一命名 番号-LTX.ext / 番号-LTX-C.ext（仅新版自身已确认中文字幕才加 -C，绝不继承旧文件 -C）；外挂字幕仅处理同名明确关联项，禁止覆盖，无法确认时保留原名；NFO、封面、海报等元数据完全不动；所有一次性开关仅在保存设置时触发一次并立即复位，不会因为重复保存而重放历史任务。",
                                                        },
                                                    }
                                                ],
                                            }
                                        ],
                                    },
                                ],
                            },
                        ],
                    },
                ],
            }
        ], {
            "_tabs": "base",
            "enabled": False,
            "notify": True,
            "notify_channel": "",
            "notify_mtype": "Plugin",
            "webdav_url": "http://127.0.0.1:19798/dav",
            "webdav_user": "",
            "webdav_pass": "",
            "zones": ["JP", "EN", "CN"],
            "custom_zones": "",
            "cloud_staging_root": "",
            "cloud_inbox_root": "",
            "local_inbox_root": "",
            "local_library_root": "",
            "media_server_root": "",
            "zone_rules": "",
            "organize_enabled": False,
            "organize_dry_run": True,
            "organize_cron": "0 */4 * * *",
            "small_ad_mb": 40,
            "extra_keep_tokens": "",
            "extra_junk_keywords": DEFAULT_EXTRA_JUNK_KEYWORDS,
            "delete_enabled": False,
            "delete_dry_run": True,
            "delete_cooldown": 15,
            "wash_guard_seconds": 300,
            "breaker_window": 60,
            "breaker_max": 5,
            "inspect_enabled": False,
            "inspect_only_on_issue": True,
            "inspect_cron": "0 15 * * *",
            "inspect_ignore_keywords": "behind the scenes,-cd2,-cd3",
            "ltx_enabled": False,
            "ltx_dry_run": True,
            "ltx_cron": "30 15 * * *",
            "avdb_url": "",
            "avdb_user": "",
            "avdb_pass": "",
            "avdb_token": "",
            "avdb_downloader": "clouddrive",
            "ltx_upgrade_censored": True,
            "ltx_upgrade_old_crack": True,
            "ltx_cleanup_old": True,
            "ltx_cutoff_date": "",
            "ltx_search_keywords": DEFAULT_LTX_SEARCH_KEYWORDS,
            "ltx_already_keywords": DEFAULT_LTX_ALREADY_KEYWORDS,
            "ltx_old_crack_keywords": DEFAULT_OLD_CRACK_KEYWORDS,
            "ltx_exclude_prefixes": DEFAULT_LTX_EXCLUDE_PREFIXES,
            "ltx_batch_limit": 5,
            "ltx_emby_url": "",
            "ltx_emby_api_key": "",
            "cu_enabled": False,
            "cu_dry_run": True,
            "cu_target_root": "",
            "cu_temp_root": "",
            "cu_backup_root": "",
            "cu_recursive": True,
            "cu_region": "JP",
            "cu_target_keywords": DEFAULT_CU_TARGET_KEYWORDS,
            "cu_old_crack_keywords": DEFAULT_CU_OLD_CRACK_KEYWORDS,
            "cu_upgrade_censored": True,
            "cu_upgrade_old_crack": True,
            "cu_cron": "0 4 * * *",
            "cu_max_per_run": 5,
            "cu_max_concurrency": 1,
            "cu_request_interval": 0.5,
            "cu_max_retries": 2,
            "cu_task_timeout": 900,
            "cu_breaker_threshold": 3,
            "cu_require_manual_confirm": True,
            "cu_submit_candidates": False,
            "cu_dashboard_status": "",
            "cu_exclude_dirs": "",
            "cu_dav_root_prefix": "/115open",
            "cu_cd2_root_prefix": "/115open",
            "cu_cd2_token_root": "",
            "cu_rename_subtitles": True,
            "cu_restore_task_id": "",
            "run_organize_now": False,
            "run_rebuild_index_now": False,
            "run_inspect_now": False,
            "run_ltx_now": False,
            "run_cu_test_now": False,
            "run_cu_scan_now": False,
            "run_cu_dry_report_now": False,
            "run_cu_confirm_all_now": False,
            "run_cu_execute_now": False,
            "run_cu_pause_now": False,
            "run_cu_resume_now": False,
            "run_cu_recover_now": False,
            "run_cu_restore_now": False,
        }

    @staticmethod
    def _extract_date_and_hm(ts: Any) -> Tuple[str, str, str]:
        """Parse string or epoch timestamp into (YYYY-MM-DD, HH:MM, full_str)."""
        if isinstance(ts, (int, float)) and ts > 0:
            s = datetime.fromtimestamp(float(ts)).strftime("%Y-%m-%d %H:%M:%S")
        else:
            s = str(ts or "").strip()
            if s and s.replace(".", "", 1).isdigit():
                try:
                    val = float(s)
                    if val > 0:
                        s = datetime.fromtimestamp(val).strftime("%Y-%m-%d %H:%M:%S")
                except (ValueError, OSError, OverflowError):
                    pass
        if len(s) >= 10 and s[4] == "-" and s[7] == "-":
            day = s[:10]
            hm = s[11:16] if len(s) >= 16 and s[10] in (" ", "T") and s[13] == ":" else "-"
            return day, hm, s
        return "未知日期", "-", s

    @staticmethod
    def _ltx_record_time(rec: dict) -> Any:
        return rec.get("completed_at") or rec.get("submitted_at") or rec.get("updated_at") or ""

    @classmethod
    def _short_time(cls, ts: Any) -> str:
        """Format YYYY-MM-DD HH:MM:SS or epoch into compact MM-DD HH:MM for title display."""
        day, hm, full = cls._extract_date_and_hm(ts)
        if day != "未知日期":
            return f"{day[5:]} {hm}" if hm != "-" else day[5:]
        return full or "-"

    @staticmethod
    def _format_size_bytes(size_bytes: Any) -> str:
        """Format byte size into human-readable GB/MB/KB string; empty when <= 0."""
        try:
            val = int(size_bytes or 0)
        except (TypeError, ValueError):
            return ""
        if val <= 0:
            return ""
        if val >= 1024 ** 3:
            gb = val / (1024 ** 3)
            return f"{gb:.1f} GB" if gb >= 10 else f"{gb:.2f} GB"
        if val >= 1024 ** 2:
            return f"{val / (1024 ** 2):.0f} MB"
        return f"{max(1, val // 1024)} KB"

    @staticmethod
    def _extract_friendly_movie_title(library_path: str, cloud_path: str = "", item_name: str = "") -> str:
        """Extract clean movie title (code + actor + year) without common root prefixes."""
        if item_name and str(item_name).strip():
            return str(item_name).strip()
        lib = str(library_path or "").replace("\\", "/").strip()
        skip_parents = {
            "", "/", ".", "JP", "EN", "CN", "VR",
            "9KG", "9KG_input", "9KG_downloads", "9KG待整理", "9KG已刮削",
        }
        if lib:
            p = PurePosixPath(lib)
            parent = p.parent.name
            stem = p.stem or p.name
            is_brand_folder = (
                parent.isascii()
                and parent.replace("_", "").replace("-", "").isalnum()
                and " " not in parent
                and len(parent) <= 12
            )
            if parent not in skip_parents and (" " in parent or (len(parent) > len(stem) and not is_brand_folder)):
                return parent
            return stem or "-"
        cloud = str(cloud_path or "").replace("\\", "/").strip()
        if cloud:
            return PurePosixPath(cloud).name or "-"
        return "-"

    @classmethod
    def _format_delete_display(cls, rec: dict) -> Tuple[str, str, str]:
        """Build (primary_title, sub_note, tooltip) for delete audit rows."""
        status = str(rec.get("status") or "")
        lib_path = str(rec.get("library_path") or "")
        cloud_path = str(rec.get("cloud_path") or "")
        item_name = str(rec.get("item_name") or "")
        cloud_size = rec.get("cloud_size") or 0
        detail = str(rec.get("detail") or "")

        legacy_detail_map = {
            "Dry-run mode: would delete cloud file & inbox .strm": "演练命中（未真实删除）",
            "Library .strm still exists after cooldown": "冷却结束后成品库 STRM 仍存在",
            "Recent NGi wash detected": "检测到近期洗版回收记录",
            "Not a hardlinked inbox item (likely legacy library)": "",
            "Inbox .strm already absent": "本地原 STRM 已不存在",
            "Resolved cloud path outside cloud_inbox": "115 路径超出管理范围",
            "WebDAV client not configured": "未配置 CD2 WebDAV",
        }

        primary = cls._extract_friendly_movie_title(lib_path, cloud_path, item_name)
        cloud_name = PurePosixPath(cloud_path.replace("\\", "/")).name if cloud_path else ""
        size_str = cls._format_size_bytes(cloud_size)

        tooltip_parts: List[str] = []
        if cloud_path:
            tooltip_parts.append(f"云端：{cloud_path}")
        if lib_path and lib_path != cloud_path:
            tooltip_parts.append(f"本地：{lib_path}")
        tooltip = "\n".join(tooltip_parts)

        if status == "DELETE_OK":
            notes: List[str] = []
            if cloud_name and cloud_name != primary:
                notes.append(f"115：{cloud_name}")
            if size_str:
                notes.append(f"释放 {size_str}")
            sub_note = " · ".join(notes)
        elif status == "DELETE_INBOX_ONLY":
            sub_note = f"云端已缺失：{cloud_name}" if cloud_name else ""
        elif status == "SKIP_NO_INDEX":
            sub_note = ""
        elif status == "DRY_DELETE":
            notes = [f"拟删 115：{cloud_name}"] if cloud_name else []
            if size_str:
                notes.append(size_str)
            sub_note = " · ".join(notes)
        else:
            sub_note = legacy_detail_map.get(detail, detail)

        return primary, sub_note, tooltip

    @classmethod
    def _format_organize_display(cls, rec: dict) -> Tuple[str, str, str]:
        """Build (display_name, sub_note, tooltip) for organize audit rows."""
        action = str(rec.get("action") or "")
        raw_path = str(rec.get("dest") or rec.get("src") or "")
        src_path = str(rec.get("src") or "")
        zone_short = cls._short_zone_name(rec.get("zone", ""))
        detail = str(rec.get("detail") or "")

        tooltip_parts: List[str] = []
        if src_path and src_path != raw_path:
            tooltip_parts.append(f"源：{src_path}")
        if raw_path:
            tooltip_parts.append(f"目标：{raw_path}")
        tooltip = "\n".join(tooltip_parts)

        if action in ("CLEAN_SUMMARY", "DRY_CLEAN_SUMMARY"):
            return "杂项与空目录清理", detail, tooltip

        if action in ("DEL_EMPTY_DIR", "DRY_DEL_EMPTY_DIR") and detail == "清理残留空文件夹":
            detail = ""

        if action in ("SKIP_EXISTS", "EXISTS") and not detail:
            skip_count = int(rec.get("skip_count") or 1)
            detail = (
                f"已连续跳过 {skip_count} 次（源目录滞留同名文件，请核查）"
                if skip_count > 1
                else "目标目录已有同名文件，源目录未动"
            )

        skip_parents = {
            "", "/", ".", "JP", "EN", "CN", "VR",
            "9KG_input", "9KG_downloads", "9KG待整理", "9KG已刮削",
        }
        if zone_short:
            skip_parents.add(zone_short)

        if raw_path:
            p = PurePosixPath(raw_path.replace("\\", "/"))
            parent = p.parent.name
            display_name = f"{parent}/{p.name}" if parent and parent not in skip_parents else (p.name or raw_path)
        else:
            display_name = "-"

        return display_name, detail, tooltip

    @staticmethod
    def _stat_chip(text: str, color: str = "default") -> dict:
        return {
            "component": "VChip",
            "props": {"size": "x-small", "color": color, "variant": "tonal"},
            "text": text,
        }

    @staticmethod
    def _status_chip_td(text: str, color: str = "default") -> dict:
        return {
            "component": "td",
            "props": {"class": "text-no-wrap"},
            "content": [
                {
                    "component": "VChip",
                    "props": {"size": "small", "color": color, "variant": "tonal"},
                    "text": text,
                }
            ],
        }

    @classmethod
    def _build_time_td(cls, ts: Any) -> dict:
        _, hm, full = cls._extract_date_and_hm(ts)
        return {
            "component": "td",
            "props": {"class": "text-no-wrap text-caption", "title": full},
            "text": hm,
        }

    @staticmethod
    def _format_actor_names(raw_actors: List[str]) -> str:
        """Deduplicate and format actor names concisely (drop unknown placeholders)."""
        deduped: List[str] = []
        seen: set = set()
        for raw in raw_actors:
            name = re.sub(r"\s+", " ", str(raw or "").strip())
            if not name or name in ("未知", "未知演员", "-"):
                continue
            key = name.lower()
            if key not in seen:
                seen.add(key)
                deduped.append(name)
        if not deduped:
            return ""
        if len(deduped) <= 2:
            return "、".join(deduped)
        head = "、".join(deduped[:2])
        return f"{head} 等{len(deduped)}人"

    @classmethod
    def _extract_actors_from_library_path(cls, library_path: str, code: str = "", zone: str = "") -> str:
        """Extract actor name(s) from scraped library folder name (with .nfo fallback if on disk)."""
        lib = str(library_path or "").replace("\\", "/").strip()
        if not lib:
            return ""
        folder = PurePosixPath(lib).parent.name.strip()
        eff_code = (code or cls._extract_record_code_label(lib, zone=zone)).strip()

        if folder:
            m_en = re.match(r"^[A-Za-z0-9._-]+\.\d{2,4}\.\d{2}\.\d{2}\s+(.+)$", folder)
            if m_en:
                rest = re.sub(r"(?:^|\s)((?:19|20)\d{2})$", "", m_en.group(1).strip()).strip()
                if rest:
                    actors = cls._format_actor_names(re.split(r"[,，/、]+", rest))
                    if actors:
                        return actors

            if eff_code:
                code_pat = re.escape(eff_code).replace(r"\-", r"[-_]?")
                m_code = re.match(rf"^{code_pat}[\s._-]+(.+)$", folder, re.I)
                if m_code:
                    rest = re.sub(r"(?:^|\s)((?:19|20)\d{2})$", "", m_code.group(1).strip()).strip()
                    if rest:
                        actors = cls._format_actor_names(re.split(r"[,，/、]+", rest))
                        if actors:
                            return actors

        p = Path(lib)
        if p.is_file():
            meta_actors = str(read_movie_nfo_meta(p, code=eff_code).get("actors") or "").strip()
            if meta_actors and meta_actors not in ("未知", "未知演员"):
                return meta_actors
        return ""

    def _build_actor_lookup(
        self,
        del_audit: List[dict],
        ltx_rows: List[dict],
    ) -> Tuple[Dict[str, str], Dict[str, str]]:
        """Build fast zero-network (by_cloud_path, by_code) actor lookups from local stores."""
        by_cloud: Dict[str, str] = {}
        by_code: Dict[str, str] = {}

        def _register(lib_p: str, cloud_p: str = "", raw_code: str = "", zone: str = "") -> None:
            raw_region = (zone.split(":", 1)[0] if ":" in zone else zone).strip().upper()
            region = raw_region if raw_region in ("JP", "EN", "CN", "GENERIC") else "GENERIC"
            eff_code = ""
            if region != "EN":
                for src_tok in (raw_code, lib_p, cloud_p):
                    if src_tok:
                        p_tok = PurePosixPath(str(src_tok).replace("\\", "/"))
                        eff_code = (
                            parse_code(p_tok.name, region)
                            or parse_code(p_tok.parent.name, region)
                            or parse_code(str(src_tok), region)
                            or ""
                        )
                        if eff_code:
                            break
            actors = self._extract_actors_from_library_path(lib_p, code=eff_code, zone=zone)
            if not actors:
                return
            cp = str(cloud_p or "").strip().rstrip("/")
            if cp and cp not in by_cloud:
                by_cloud[cp] = actors
            if eff_code:
                ck = eff_code.upper()
                if ck not in by_code:
                    by_code[ck] = actors

        if self._index is not None:
            try:
                for row in self._index.list_links():
                    _register(
                        str(row.get("library_path") or ""),
                        str(row.get("cloud_path") or ""),
                        zone=str(row.get("zone_name") or ""),
                    )
            except Exception:
                pass

        for r in ltx_rows:
            _register(
                str(r.get("old_library_path") or ""),
                str(r.get("old_cloud_path") or ""),
                raw_code=str(r.get("code") or ""),
                zone=str(r.get("zone_name") or ""),
            )

        for r in del_audit:
            _register(
                str(r.get("library_path") or ""),
                str(r.get("cloud_path") or ""),
                raw_code=str(r.get("item_name") or ""),
                zone=str(r.get("zone") or ""),
            )

        return by_cloud, by_code

    def _lookup_actor_on_disk_by_code(self, code: str, zone: str = "") -> str:
        """O(1) local brand-dir lookup for newly scraped movies not yet in InodeIndex."""
        raw_region = (zone.split(":", 1)[0] if ":" in zone else zone).strip().upper()
        if raw_region == "EN" or not code or "-" not in code or not self._rules:
            return ""
        zone_short = self._short_zone_name(zone)
        prefix = code.split("-", 1)[0].upper()
        code_l = code.lower()
        for rule in self._rules:
            if zone and rule.name != zone and self._short_zone_name(rule.name) != zone_short:
                continue
            brand_dir = Path(rule.local_library) / prefix
            if not brand_dir.is_dir():
                continue
            try:
                for child in sorted(brand_dir.iterdir()):
                    if not child.is_dir():
                        continue
                    cname = child.name.lower()
                    if (
                        cname == code_l
                        or cname.startswith(code_l + " ")
                        or cname.startswith(code_l + "-")
                        or cname.startswith(code_l + "_")
                    ):
                        actors = self._extract_actors_from_library_path(
                            str(child / "x.strm"), code=code, zone=zone or rule.name
                        )
                        if actors:
                            return actors
            except OSError:
                continue
        return ""

    def _resolve_actor_label(
        self,
        *,
        library_path: str = "",
        cloud_path: str = "",
        code: str = "",
        zone: str = "",
        by_cloud: Dict[str, str],
        by_code: Dict[str, str],
        disk_cache: Dict[Tuple[str, str], str],
    ) -> str:
        if library_path:
            actors = self._extract_actors_from_library_path(library_path, code=code, zone=zone)
            if actors:
                return actors
        cp = str(cloud_path or "").strip().rstrip("/")
        if cp and cp in by_cloud:
            return by_cloud[cp]
        ck = str(code or "").strip().upper()
        if ck and ck in by_code:
            return by_code[ck]
        if ck:
            cache_key = (ck, str(zone or ""))
            if cache_key not in disk_cache:
                disk_cache[cache_key] = self._lookup_actor_on_disk_by_code(ck, zone)
            if disk_cache[cache_key]:
                return disk_cache[cache_key]
        return "-"

    @staticmethod
    def _build_main_note_cell(primary: str, sub_note: str = "", tooltip: str = "") -> dict:
        content = [{"component": "div", "props": {"class": "font-weight-medium"}, "text": primary}]
        if sub_note:
            content.append(
                {"component": "div", "props": {"class": "text-caption text-medium-emphasis"}, "text": sub_note}
            )
        cell: Dict[str, Any] = {"component": "td", "content": content}
        if tooltip:
            cell["props"] = {"title": tooltip}
        return cell

    @classmethod
    def _build_delete_stat_chips(cls, records: List[dict], *, dry_run: bool = False) -> List[dict]:
        chips: List[dict] = []
        if dry_run:
            chips.append(cls._stat_chip("演练", "primary"))
        error_statuses = {"ERROR", "ERR_NO_WEBDAV", "CIRCUIT_BREAKER", "SKIP_PATH_OUTSIDE"}
        deleted_cloud = sum(1 for r in records if r.get("status") == "DELETE_OK")
        cleaned_residual = sum(1 for r in records if r.get("status") == "DELETE_INBOX_ONLY")
        errors = sum(1 for r in records if r.get("status") in error_statuses)
        skipped = sum(
            1
            for r in records
            if (str(r.get("status", "")).startswith("SKIP_") and r.get("status") not in error_statuses)
            or r.get("status") == "DRY_DELETE"
        )
        total_freed = sum(int(r.get("cloud_size") or 0) for r in records if r.get("status") == "DELETE_OK")
        if deleted_cloud > 0:
            chips.append(cls._stat_chip(f"已删云端 {deleted_cloud}", "success"))
        freed_str = cls._format_size_bytes(total_freed)
        if freed_str:
            chips.append(cls._stat_chip(f"释放 {freed_str}", "success"))
        if cleaned_residual > 0:
            chips.append(cls._stat_chip(f"清残留 {cleaned_residual}", "info"))
        if skipped > 0:
            chips.append(cls._stat_chip(f"跳过 {skipped}", "default"))
        if errors > 0:
            chips.append(cls._stat_chip(f"异常 {errors}", "error"))
        return chips

    @classmethod
    def _build_organize_stat_chips(
        cls,
        records: List[dict],
        *,
        dry_run: bool = False,
        exists_override: Optional[int] = None,
    ) -> List[dict]:
        chips: List[dict] = []
        if dry_run:
            chips.append(cls._stat_chip("演练", "primary"))
        moved_cnt = sum(1 for r in records if r.get("action") in ("MOVED", "MOVE_OK", "DRY_MOVE"))
        exists_cnt = (
            exists_override
            if exists_override is not None
            else sum(1 for r in records if r.get("action") in ("SKIP_EXISTS", "EXISTS"))
        )
        quar_cnt = sum(1 for r in records if r.get("action") in ("QUARANTINE", "DRY_QUARANTINE"))
        err_cnt = sum(1 for r in records if r.get("action") == "ERROR")
        clean_cnt = sum(1 for r in records if r.get("action") in ("CLEAN_SUMMARY", "DRY_CLEAN_SUMMARY"))
        unparsed_cnt = sum(1 for r in records if r.get("action") == "UNPARSED")

        if moved_cnt > 0:
            chips.append(cls._stat_chip(f"已转移 {moved_cnt}", "success"))
        if exists_cnt > 0:
            chips.append(cls._stat_chip(f"滞留撞名 {exists_cnt}", "warning"))
        if quar_cnt > 0:
            chips.append(cls._stat_chip(f"隔离 {quar_cnt}", "warning"))
        if err_cnt > 0:
            chips.append(cls._stat_chip(f"报错 {err_cnt}", "error"))
        if moved_cnt == 0 and exists_cnt == 0 and quar_cnt == 0 and err_cnt == 0:
            if clean_cnt > 0:
                chips.append(cls._stat_chip(f"已清杂 {clean_cnt}", "info"))
            if unparsed_cnt > 0:
                chips.append(cls._stat_chip(f"未识别 {unparsed_cnt}", "default"))
        if not chips:
            chips.append(cls._stat_chip("无变更", "default"))
        return chips

    @classmethod
    def _build_ltx_stat_chips(cls, counts: Dict[str, int], *, dry_run: bool = False) -> List[dict]:
        chips: List[dict] = []
        if dry_run:
            chips.append(cls._stat_chip("演练", "primary"))
        completed = int(counts.get("COMPLETED", 0) or 0)
        candidate = int(counts.get("CANDIDATE", 0) or 0)
        submitted = int(counts.get("SUBMITTED", 0) or 0)
        review = int(counts.get("REVIEW", 0) or 0)
        failed = int(counts.get("FAILED", 0) or 0)
        if completed > 0:
            chips.append(cls._stat_chip(f"已完成 {completed}", "success"))
        if candidate > 0:
            chips.append(cls._stat_chip(f"待推 {candidate}", "info"))
        if submitted > 0:
            chips.append(cls._stat_chip(f"已推送 {submitted}", "primary"))
        if review > 0:
            chips.append(cls._stat_chip(f"复核 {review}", "warning"))
        if failed > 0:
            chips.append(cls._stat_chip(f"失败 {failed}", "error"))
        if not chips:
            chips.append(cls._stat_chip("暂无记录", "default"))
        return chips

    @classmethod
    def _group_records_by_day(cls, records: List[dict], time_fn: Any) -> List[Tuple[str, List[dict]]]:
        """Group records by YYYY-MM-DD descending (unknown dates last), preserving order within each day."""
        buckets: Dict[str, List[dict]] = {}
        for rec in records:
            day, _, _ = cls._extract_date_and_hm(time_fn(rec))
            buckets.setdefault(day, []).append(rec)
        ordered_days = sorted((d for d in buckets if d != "未知日期"), reverse=True)
        if "未知日期" in buckets:
            ordered_days.append("未知日期")
        return [(d, buckets[d]) for d in ordered_days]

    @staticmethod
    def _extract_record_code_label(*candidates: str, zone: str = "") -> str:
        """Extract concise movie code (or truncated clean stem for EN/free CN) from path/title candidates."""
        raw_region = (zone.split(":", 1)[0] if ":" in zone else zone).strip().upper()
        region = raw_region if raw_region in ("JP", "EN", "CN", "GENERIC") else "GENERIC"
        media_exts = {
            ".strm", ".mp4", ".mkv", ".avi", ".wmv", ".mov", ".m4v",
            ".ts", ".m2ts", ".iso", ".flv", ".webm", ".vob", ".mpg", ".mpeg", ".nfo",
        }
        non_empty: List[str] = []
        for cand in candidates:
            s = str(cand or "").strip()
            if not s:
                continue
            non_empty.append(s)
            p = PurePosixPath(s.replace("\\", "/"))
            for token in (p.name, p.parent.name, s):
                if token and token not in ("/", "."):
                    code = parse_code(token, region)
                    if code:
                        return code

        for s in non_empty:
            p = PurePosixPath(s.replace("\\", "/"))
            stem = p.stem if p.suffix.lower() in media_exts else p.name
            stem = (stem or s).strip()
            if stem:
                return f"{stem[:20]}…" if len(stem) > 22 else stem
        return ""

    @staticmethod
    def _format_day_code_preview(labels: List[str], max_items: int = 6) -> Tuple[str, str]:
        """Deduplicate per-day movie codes/labels and format compact preview + full tooltip."""
        deduped: List[str] = []
        seen: set = set()
        for raw in labels:
            lbl = str(raw or "").strip()
            if not lbl:
                continue
            key = lbl.upper()
            if key not in seen:
                seen.add(key)
                deduped.append(lbl)
        if not deduped:
            return "", ""
        full_text = " · ".join(deduped)
        if len(deduped) <= max_items:
            return full_text, full_text
        head = " · ".join(deduped[:max_items])
        return f"{head} +{len(deduped) - max_items}", full_text

    @classmethod
    def _build_daily_history_panel(
        cls,
        *,
        title: str,
        chips: List[dict],
        latest_time: str,
        headers: List[str],
        day_entries: List[Tuple[str, List[dict], Tuple[str, str], List[dict]]],
        empty_text: str,
        total_days: int = 0,
        shown_days: Optional[int] = None,
    ) -> dict:
        """Build a two-level collapsible panel: category summary -> per-day expandable tables."""
        title_items: List[dict] = [
            {"component": "span", "props": {"class": "text-subtitle-2 font-weight-bold me-1"}, "text": title},
            *chips,
        ]
        if latest_time:
            title_items.append(
                {
                    "component": "span",
                    "props": {"class": "text-caption text-medium-emphasis ms-auto"},
                    "text": f"最近 {latest_time}",
                }
            )

        if day_entries:
            day_panels: List[dict] = []
            for day_str, day_chips, day_preview, day_rows in day_entries:
                preview_text, preview_tooltip = day_preview
                day_title_items: List[dict] = [
                    {
                        "component": "span",
                        "props": {"class": "text-body-2 font-weight-medium me-1"},
                        "text": day_str,
                    },
                    *day_chips,
                ]
                if preview_text:
                    day_title_items.append(
                        {
                            "component": "span",
                            "props": {
                                "class": "text-caption text-medium-emphasis ms-1 text-truncate",
                                "style": "max-width: 65%;",
                                "title": preview_tooltip or preview_text,
                            },
                            "text": preview_text,
                        }
                    )
                day_panels.append(
                    {
                        "component": "VExpansionPanel",
                        "content": [
                            {
                                "component": "VExpansionPanelTitle",
                                "props": {"class": "py-2"},
                                "content": [
                                    {
                                        "component": "div",
                                        "props": {
                                            "class": "d-flex align-center flex-wrap ga-2 w-100 pe-2",
                                            "style": "min-width: 0;",
                                        },
                                        "content": day_title_items,
                                    }
                                ],
                            },
                            {
                                "component": "VExpansionPanelText",
                                "content": [
                                    {
                                        "component": "VTable",
                                        "props": {"hover": True, "density": "compact"},
                                        "content": [
                                            {
                                                "component": "thead",
                                                "content": [
                                                    {
                                                        "component": "tr",
                                                        "content": [{"component": "th", "text": h} for h in headers],
                                                    }
                                                ],
                                            },
                                            {"component": "tbody", "content": day_rows},
                                        ],
                                    }
                                ],
                            },
                        ],
                    }
                )
            panel_body: List[dict] = [
                {
                    "component": "VExpansionPanels",
                    "props": {"multiple": True, "variant": "accordion"},
                    "content": day_panels,
                }
            ]
            actual_shown_days = len(day_entries) if shown_days is None else shown_days
            if total_days > actual_shown_days:
                panel_body.append(
                    {
                        "component": "div",
                        "props": {"class": "text-caption text-medium-emphasis mt-2"},
                        "text": f"仅展示最近 {actual_shown_days} 天，共 {total_days} 天记录。",
                    }
                )
        else:
            panel_body = [
                {"component": "div", "props": {"class": "text-body-2 text-medium-emphasis"}, "text": empty_text}
            ]

        return {
            "component": "VExpansionPanel",
            "content": [
                {
                    "component": "VExpansionPanelTitle",
                    "content": [
                        {
                            "component": "div",
                            "props": {"class": "d-flex align-center flex-wrap ga-2 w-100 pe-2"},
                            "content": title_items,
                        }
                    ],
                },
                {
                    "component": "VExpansionPanelText",
                    "content": panel_body,
                },
            ],
        }

    _CU_STATUS_STYLE: Dict[str, Tuple[str, str]] = {
        ST_UP_TO_DATE: ("已达标", "success"),
        ST_PENDING: ("待候选", "info"),
        ST_READY: ("待确认", "warning"),
        ST_CONFIRMED: ("已确认·待执行", "primary"),
        ST_NEEDS_REVIEW: ("待人工确认", "warning"),
        ST_SKIP: ("跳过", "default"),
        ST_EXECUTING: ("处理中", "warning"),
        ST_COMPLETED: ("成功", "success"),
        ST_FAILED: ("失败", "error"),
        ST_ROLLED_BACK: ("已回滚", "info"),
        ST_ROLLBACK_FAILED: ("回滚失败", "error"),
        ST_RESTORED: ("已恢复备份", "primary"),
    }

    def _build_cu_dashboard_section(self) -> Optional[dict]:
        if self._cu_store is None:
            return None
        counts = self._cu_store.counts_by_status()
        last_scan_at = self._cu_store.get_meta("last_scan_at", "")
        if not (self._cu_enabled or counts or last_scan_at):
            return None
        try:
            scan_summary = json.loads(self._cu_store.get_meta("last_scan_summary", "{}") or "{}")
            if not isinstance(scan_summary, dict):
                scan_summary = {}
        except Exception:
            scan_summary = {}
        paused = self._cu_store.is_paused()
        filter_status = (self._cu_dashboard_status or "").strip().upper()
        task_rows = self._cu_store.list_tasks(
            statuses=[filter_status] if filter_status else None, limit=200
        )
        scanned_videos = int(scan_summary.get("video_files") or 0)
        excluded_dirs = int(scan_summary.get("excluded_dirs") or 0)
        duplicate_codes = int(scan_summary.get("duplicate_codes") or 0)
        candidates_found = int(scan_summary.get("candidates_found") or 0)
        submitted_downloads = int(scan_summary.get("submitted_downloads") or 0)
        subtitles_planned = int(scan_summary.get("subtitles_planned") or 0)
        stat_defs = [
            ("扫描视频", scanned_videos, "default"),
            ("排除目录", excluded_dirs, "default"),
            ("已达标", counts.get(ST_UP_TO_DATE, 0), "success"),
            ("待处理", counts.get(ST_PENDING, 0), "info"),
            ("重复标识", duplicate_codes, "warning"),
            ("候选文件", candidates_found, "info"),
            ("待确认", counts.get(ST_READY, 0) + counts.get(ST_CONFIRMED, 0), "warning"),
            ("待人工确认", counts.get(ST_NEEDS_REVIEW, 0), "warning"),
            ("处理中", counts.get(ST_EXECUTING, 0), "warning"),
            ("成功", counts.get(ST_COMPLETED, 0), "success"),
            ("跳过", counts.get(ST_SKIP, 0), "default"),
            ("失败", counts.get(ST_FAILED, 0) + counts.get(ST_ROLLBACK_FAILED, 0), "error"),
            ("已回滚", counts.get(ST_ROLLED_BACK, 0), "info"),
            ("已恢复", counts.get(ST_RESTORED, 0), "primary"),
            ("字幕拟重命名", subtitles_planned, "default"),
        ]
        chip_row = {
            "component": "VRow",
            "props": {"class": "mt-1"},
            "content": [
                {
                    "component": "VCol",
                    "props": {"cols": 12},
                    "content": [
                        {
                            "component": "div",
                            "props": {"class": "d-flex flex-wrap ga-1"},
                            "content": [self._stat_chip(f"{label} {val}", color) for label, val, color in stat_defs],
                        }
                    ],
                }
            ],
        }

        def _cell(text: str, tooltip: Optional[str] = None) -> dict:
            props: Dict[str, Any] = {}
            if tooltip:
                props["title"] = tooltip
            return {"component": "td", "text": str(text or "-"), "props": props}

        def _candidate_text(rec: dict) -> str:
            st = str(rec.get("status") or "")
            cand_path = str(rec.get("candidate_path") or "")
            tid = int(rec.get("submitted_tid") or 0)
            csize = int(rec.get("candidate_size") or 0)
            if cand_path and st not in (ST_PENDING, ST_SKIP, ST_UP_TO_DATE):
                size_note = f"（{csize} 字节）" if csize > 0 else ""
                return f"已匹配 {PurePosixPath(cand_path).name}{size_note}"
            if tid > 0:
                return f"已提交 AVdb tid={tid}，等待落盘核验"
            if st == ST_PENDING:
                return "未找到候选，等待下载/落盘"
            if cand_path:
                return f"候选 {PurePosixPath(cand_path).name}"
            return "-"

        def _subtitle_text(rec: dict) -> str:
            st = str(rec.get("subtitle_status") or "")
            detail = str(rec.get("subtitle_detail") or "")
            labels = {
                "none": "无可关联字幕",
                "planned": "计划重命名",
                "renamed": "已重命名",
                "kept": "保留原名",
                "partial": "部分重命名",
                "failed": "重命名失败",
                "restored": "已随恢复还原",
                "restore_partial": "还原部分完成",
            }
            if not st and not detail:
                return "-"
            return f"{labels.get(st, st)}{('：' + detail) if detail else ''}"

        def _rollback_text(rec: dict) -> str:
            st = str(rec.get("status") or "")
            if st == ST_ROLLED_BACK:
                return "已回滚（旧版已恢复原位）"
            if st == ST_ROLLBACK_FAILED:
                return "回滚失败（需人工核验备份）"
            if st == ST_RESTORED:
                return "已恢复备份旧版"
            if st == ST_COMPLETED:
                return "已完成（可按任务 ID 恢复备份）"
            return "-"

        rows = []
        for rec in task_rows:
            st = str(rec.get("status") or "")
            st_label, st_color = self._CU_STATUS_STYLE.get(st, (st, "default"))
            orig_name = str(rec.get("orig_name") or "-")
            orig_path = str(rec.get("orig_path") or "")
            new_path = str(rec.get("new_path") or "")
            backup_path = str(rec.get("backup_path") or "")
            reason = str(rec.get("skip_reason") or "")
            detail = str(rec.get("detail") or "")
            stiming = "·演练" if "演练" in detail else ""
            rows.append(
                {
                    "component": "tr",
                    "content": [
                        {"component": "td", "text": f"#{rec.get('id')}"},
                        _cell(rec.get("media_key") or "-"),
                        _cell(f"{orig_name} · {orig_path}" if orig_path else orig_name, orig_path),
                        _cell(new_path or "-", new_path),
                        _cell(backup_path or "-", backup_path),
                        self._status_chip_td(f"{st_label}{stiming}", st_color),
                        _cell(_candidate_text(rec)),
                        _cell(_subtitle_text(rec), str(rec.get("subtitle_detail") or "")),
                        _cell(reason or detail or "-", f"{reason}\n{detail}".strip()),
                        _cell(_rollback_text(rec)),
                        _cell(self._short_time(rec.get("created_at"))),
                        _cell(self._short_time(rec.get("updated_at"))),
                    ],
                }
            )
        if not rows:
            rows.append(
                {
                    "component": "tr",
                    "content": [
                        {
                            "component": "td",
                            "props": {"colspan": 12, "class": "text-caption text-medium-emphasis"},
                            "text": "当前筛选条件下暂无任务记录",
                        }
                    ],
                }
            )

        alert_text = (
            f"115 网盘直接洗版 · 纯云端独立任务看板 ｜ 最近扫描：{last_scan_at or '尚未扫描'}"
            f" ｜ 扫描视频：{scanned_videos} ｜ 排除目录：{excluded_dirs} ｜ 重复标识：{duplicate_codes}"
            f" ｜ 候选文件：{candidates_found}（已提交 AVdb {submitted_downloads}）"
            f" ｜ 任务总数：{self._cu_store.count_scanned_total()} ｜ 运行状态：{'已暂停' if paused else '正常'}"
            f" ｜ 当前筛选：{filter_status or '全部'}（可在配置页「看板任务状态筛选」切换）"
        )
        table = {
            "component": "VTable",
            "props": {"hover": True, "density": "compact"},
            "content": [
                {
                    "component": "thead",
                    "content": [
                        {
                            "component": "tr",
                            "content": [
                                {"component": "th", "text": "ID"},
                                {"component": "th", "text": "媒体标识符"},
                                {"component": "th", "text": "原文件（名称 · 路径）"},
                                {"component": "th", "text": "最终文件（新路径）"},
                                {"component": "th", "text": "备份路径"},
                                {"component": "th", "text": "状态"},
                                {"component": "th", "text": "候选下载状态"},
                                {"component": "th", "text": "字幕保留/重命名结果"},
                                {"component": "th", "text": "跳过/失败原因与说明"},
                                {"component": "th", "text": "回滚/恢复状态"},
                                {"component": "th", "text": "创建时间"},
                                {"component": "th", "text": "最后更新"},
                            ],
                        }
                    ],
                },
                {"component": "tbody", "content": rows},
            ],
        }
        alert = {
            "component": "VAlert",
            "props": {"type": "warning" if paused else "info", "variant": "tonal", "text": alert_text},
        }
        return {
            "component": "VRow",
            "props": {"class": "mt-2"},
            "content": [
                {
                    "component": "VCol",
                    "props": {"cols": 12},
                    "content": [
                        {
                            "component": "div",
                            "props": {"class": "d-flex align-center mb-1"},
                            "content": [
                                {"component": "div", "props": {"class": "text-subtitle-1"}, "text": "115 网盘直接洗版（独立云端模式）"},
                            ],
                        },
                        alert,
                        chip_row,
                        table,
                    ],
                }
            ],
        }

    def get_page(self) -> List[dict]:
        health = self.get_data("last_health_report") or {}
        del_audit = self.get_data("delete_audit") or []
        org_audit = self.get_data("organize_audit") or []
        last_org = self.get_data("last_organize_summary") or {}
        last_ltx = self.get_data("last_ltx_summary") or {}
        if self._ltx_store:
            if hasattr(self._ltx_store, "list_non_candidate"):
                ltx_history_rows = self._ltx_store.list_non_candidate(MAX_LTX_HISTORY_ROWS)
            else:
                ltx_history_rows = [
                    r for r in self._ltx_store.recent(MAX_LTX_HISTORY_ROWS) if r.get("status") != "CANDIDATE"
                ]
            if hasattr(self._ltx_store, "list_by_status"):
                ltx_candidate_rows = sorted(
                    self._ltx_store.list_by_status("CANDIDATE"),
                    key=lambda r: str(r.get("code") or "").upper(),
                )
            else:
                ltx_candidate_rows = []
            ltx_counts = self._ltx_store.summary_counts()
        else:
            ltx_history_rows = []
            ltx_candidate_rows = []
            ltx_counts = {}
        by_cloud_actors, by_code_actors = self._build_actor_lookup(
            del_audit, ltx_history_rows + ltx_candidate_rows[:MAX_LTX_CANDIDATE_ROWS]
        )
        actor_disk_cache: Dict[Tuple[str, str], str] = {}

        sections: List[dict] = []

        # 1. Health summary table (kept expanded at top)
        zones = health.get("zones") or []
        if zones:
            rows = []
            for z in zones:
                rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": self._short_zone_name(z.get("zone", ""))},
                            {"component": "td", "text": f"{z.get('lib_total', 0)} 部"},
                            {"component": "td", "text": f"{z.get('inbox_total', 0)}（漏刮 {z.get('inbox_unlinked', 0)}）"},
                            {"component": "td", "text": self._format_health_issue_summary(z)},
                        ],
                    }
                )
            sections.append(
                {
                    "component": "VRow",
                    "content": [
                        {
                            "component": "VCol",
                            "props": {"cols": 12},
                            "content": [
                                {
                                    "component": "VAlert",
                                    "props": {
                                        "type": "warning" if health.get("total_issues", 0) > 0 else "success",
                                        "variant": "tonal",
                                        "text": f"最新巡检：{health.get('checked_at', '-')} ｜ 硬链索引：{health.get('indexed_links', 0)} 部 ｜ 异常项：{health.get('total_issues', 0)}",
                                    },
                                },
                                {
                                    "component": "VTable",
                                    "props": {"hover": True, "density": "compact"},
                                    "content": [
                                        {
                                            "component": "thead",
                                            "content": [
                                                {
                                                    "component": "tr",
                                                    "content": [
                                                        {"component": "th", "text": "分区"},
                                                        {"component": "th", "text": "已入库"},
                                                        {"component": "th", "text": "硬链"},
                                                        {"component": "th", "text": "元数据状态"},
                                                    ],
                                                }
                                            ],
                                        },
                                        {"component": "tbody", "content": rows},
                                    ],
                                },
                            ],
                        }
                    ],
                }
            )

        history_panels: List[dict] = []

        # 2. Delete sync audit panel (collapsible with stat chips)
        delete_status_map = {
            "DELETE_OK": ("已删115和本地STRM", "success"),
            "DELETE_INBOX_ONLY": ("115无文件·已清残留STRM", "info"),
            "DRY_DELETE": ("演练命中（未真删）", "primary"),
            "SKIP_STILL_EXISTS": ("未删115·片源仍在", "default"),
            "SKIP_WASH_SIBLING": ("未删115·保留新版", "warning"),
            "SKIP_WASH_RECYCLE": ("未删115·刚洗版保护", "warning"),
            "SKIP_WASH_ACTIVE": ("未删115·洗版进行中", "warning"),
            "SKIP_NO_INDEX": ("跳过无硬链strm", "default"),
            "SKIP_INBOX_GONE": ("未删115·本地已空", "default"),
            "SKIP_STILL_LINKED": ("未删115·仍有硬链", "warning"),
            "SKIP_PATH_OUTSIDE": ("拦截·路径超出范围", "error"),
            "CIRCUIT_BREAKER": ("已熔断·防批量误删", "error"),
            "ERR_NO_WEBDAV": ("未配WebDAV", "error"),
            "ERROR": ("执行异常", "error"),
        }
        if del_audit:
            del_chips = self._build_delete_stat_chips(del_audit, dry_run=bool(self._delete_dry_run))
            del_day_groups = self._group_records_by_day(del_audit, lambda r: r.get("time", ""))
            del_day_entries: List[Tuple[str, List[dict], Tuple[str, str], List[dict]]] = []
            for day_str, recs in del_day_groups[:MAX_DAILY_GROUPS]:
                day_chips = self._build_delete_stat_chips(recs, dry_run=False)
                primary_del_recs = [
                    r for r in recs if r.get("status") in ("DELETE_OK", "DELETE_INBOX_ONLY", "DRY_DELETE")
                ] or recs
                del_preview = self._format_day_code_preview(
                    [
                        self._extract_record_code_label(
                            r.get("item_name", ""),
                            r.get("cloud_path", ""),
                            r.get("library_path", ""),
                            zone=r.get("zone", ""),
                        )
                        for r in primary_del_recs
                    ]
                )
                day_rows = []
                for rec in recs:
                    raw_st = rec.get("status", "")
                    st_label, st_color = delete_status_map.get(raw_st, (raw_st, "default"))
                    primary, sub_note, tooltip = self._format_delete_display(rec)
                    del_zone = str(rec.get("zone") or "")
                    del_code = self._extract_record_code_label(
                        rec.get("item_name", ""),
                        rec.get("cloud_path", ""),
                        rec.get("library_path", ""),
                        zone=del_zone,
                    )
                    actor_text = self._resolve_actor_label(
                        library_path=str(rec.get("library_path") or ""),
                        cloud_path=str(rec.get("cloud_path") or ""),
                        code=del_code,
                        zone=del_zone,
                        by_cloud=by_cloud_actors,
                        by_code=by_code_actors,
                        disk_cache=actor_disk_cache,
                    )
                    day_rows.append(
                        {
                            "component": "tr",
                            "content": [
                                self._build_time_td(rec.get("time", "")),
                                self._status_chip_td(st_label, st_color),
                                {
                                    "component": "td",
                                    "props": {"class": "text-no-wrap"},
                                    "text": self._short_zone_name(del_zone),
                                },
                                {
                                    "component": "td",
                                    "props": {"class": "text-no-wrap text-body-2"},
                                    "text": actor_text,
                                },
                                self._build_main_note_cell(primary, sub_note=sub_note, tooltip=tooltip),
                            ],
                        }
                    )
                del_day_entries.append((day_str, day_chips, del_preview, day_rows))

            history_panels.append(
                self._build_daily_history_panel(
                    title="Emby 删片清 115",
                    chips=del_chips,
                    latest_time=self._short_time(del_audit[0].get("time", "")),
                    headers=["时间", "状态", "分区", "演员", "影片与备注"],
                    day_entries=del_day_entries,
                    empty_text="暂无 Emby 删片联动记录",
                    total_days=len(del_day_groups),
                )
            )

        # 3. Organize audit panel (collapsible with stat chips + daily sub-panels)
        org_action_map = {
            "MOVED": ("已清洗转移", "success"),
            "MOVE_OK": ("已清洗转移", "success"),
            "DRY_MOVE": ("演练拟转移", "primary"),
            "CLEAN_SUMMARY": ("已清杂项", "info"),
            "DRY_CLEAN_SUMMARY": ("演练拟清杂", "info"),
            "DEL_JUNK": ("已清广告杂项", "info"),
            "DRY_DEL_JUNK": ("演练拟清杂", "info"),
            "DEL_EMPTY_DIR": ("已清残留空目录", "info"),
            "DRY_DEL_EMPTY_DIR": ("演练拟清空目录", "info"),
            "QUARANTINE": ("异常名已隔离", "warning"),
            "DRY_QUARANTINE": ("演练拟隔离", "warning"),
            "UNPARSED": ("未识别跳过", "default"),
            "EXISTS": ("目标已存在", "default"),
            "SKIP_EXISTS": ("目标已存在", "default"),
            "ERROR": ("执行报错", "error"),
        }
        if last_org or org_audit:
            display_org = self._prepare_organize_display_records(org_audit)
            org_exists = int(last_org.get("exists", 0) or 0) if last_org else None
            org_chips = self._build_organize_stat_chips(
                display_org,
                dry_run=bool(last_org.get("dry_run")) if last_org else False,
                exists_override=org_exists,
            )
            org_day_groups = self._group_records_by_day(display_org, lambda r: r.get("time", ""))
            org_day_entries: List[Tuple[str, List[dict], Tuple[str, str], List[dict]]] = []
            for day_str, recs in org_day_groups[:MAX_DAILY_GROUPS]:
                day_chips = self._build_organize_stat_chips(recs, dry_run=False, exists_override=None)
                primary_org_recs = [
                    r for r in recs if r.get("action") in ("MOVE_OK", "MOVED", "DRY_MOVE")
                ] or [
                    r for r in recs if r.get("action") not in ("CLEAN_SUMMARY", "DRY_CLEAN_SUMMARY")
                ]
                org_preview = self._format_day_code_preview(
                    [
                        self._extract_record_code_label(
                            r.get("dest", ""),
                            r.get("src", ""),
                            zone=r.get("zone", ""),
                        )
                        for r in primary_org_recs
                    ]
                )
                day_rows = []
                for rec in recs:
                    raw_act = rec.get("action", "")
                    act_label, act_color = org_action_map.get(raw_act, (raw_act, "default"))
                    display_name, sub_note, tooltip = self._format_organize_display(rec)
                    org_zone = str(rec.get("zone") or "")
                    if raw_act in ("CLEAN_SUMMARY", "DRY_CLEAN_SUMMARY"):
                        actor_text = "-"
                    else:
                        org_code = self._extract_record_code_label(
                            rec.get("dest", ""),
                            rec.get("src", ""),
                            zone=org_zone,
                        )
                        actor_text = self._resolve_actor_label(
                            cloud_path=str(rec.get("dest") or ""),
                            code=org_code,
                            zone=org_zone,
                            by_cloud=by_cloud_actors,
                            by_code=by_code_actors,
                            disk_cache=actor_disk_cache,
                        )
                    day_rows.append(
                        {
                            "component": "tr",
                            "content": [
                                self._build_time_td(rec.get("time", "")),
                                self._status_chip_td(act_label, act_color),
                                {
                                    "component": "td",
                                    "props": {"class": "text-no-wrap"},
                                    "text": self._short_zone_name(org_zone),
                                },
                                {
                                    "component": "td",
                                    "props": {"class": "text-no-wrap text-body-2"},
                                    "text": actor_text,
                                },
                                self._build_main_note_cell(display_name, sub_note=sub_note, tooltip=tooltip),
                            ],
                        }
                    )
                org_day_entries.append((day_str, day_chips, org_preview, day_rows))

            org_latest = self._short_time(last_org.get("time") or (display_org[0].get("time") if display_org else ""))
            history_panels.append(
                self._build_daily_history_panel(
                    title="云端清洗转移",
                    chips=org_chips,
                    latest_time=org_latest,
                    headers=["时间", "动作", "分区", "演员", "文件与备注"],
                    day_entries=org_day_entries,
                    empty_text="最近整理无变更条目",
                    total_days=len(org_day_groups),
                )
            )

        # 4. LTX upgrade queue panel (collapsible with stat chips + daily sub-panels)
        ltx_status_map = {
            "CANDIDATE": ("待推送下载", "info"),
            "SUBMITTED": ("已推送AVdb下载", "primary"),
            "COMPLETED": ("已完成洗版", "success"),
            "REVIEW": ("需人工复核", "warning"),
            "FAILED": ("推送失败", "error"),
            "SKIPPED": ("已跳过", "default"),
        }
        if last_ltx or ltx_history_rows or ltx_candidate_rows:
            ltx_chips = self._build_ltx_stat_chips(
                ltx_counts,
                dry_run=bool(last_ltx.get("dry_run", False)) if last_ltx else False,
            )

            def _render_ltx_row(rec: dict) -> dict:
                st_label, st_color = ltx_status_map.get(rec.get("status", ""), (rec.get("status", ""), "default"))
                reason_cn = "有码未破解" if rec.get("reason") == "censored" else "老破解版"
                actor_text = self._resolve_actor_label(
                    library_path=str(rec.get("old_library_path") or ""),
                    cloud_path=str(rec.get("old_cloud_path") or ""),
                    code=str(rec.get("code") or ""),
                    zone=str(rec.get("zone_name") or ""),
                    by_cloud=by_cloud_actors,
                    by_code=by_code_actors,
                    disk_cache=actor_disk_cache,
                )
                return {
                    "component": "tr",
                    "content": [
                        self._build_time_td(self._ltx_record_time(rec)),
                        {"component": "td", "props": {"class": "text-no-wrap font-weight-medium"}, "text": rec.get("code", "")},
                        {"component": "td", "props": {"class": "text-no-wrap text-body-2"}, "text": actor_text},
                        self._status_chip_td(st_label, st_color),
                        self._build_main_note_cell(reason_cn, sub_note=str(rec.get("detail") or "")),
                    ],
                }

            ltx_day_entries: List[Tuple[str, List[dict], Tuple[str, str], List[dict]]] = []
            if ltx_candidate_rows:
                cand_chips = self._build_ltx_stat_chips({"CANDIDATE": len(ltx_candidate_rows)}, dry_run=False)
                cand_preview = self._format_day_code_preview(
                    [str(r.get("code") or "").strip() for r in ltx_candidate_rows if r.get("code")]
                )
                cand_rows = [_render_ltx_row(rec) for rec in ltx_candidate_rows[:MAX_LTX_CANDIDATE_ROWS]]
                if len(ltx_candidate_rows) > MAX_LTX_CANDIDATE_ROWS:
                    cand_rows.append(
                        {
                            "component": "tr",
                            "content": [
                                {
                                    "component": "td",
                                    "props": {"colspan": 5, "class": "text-caption text-medium-emphasis"},
                                    "text": f"仅展示前 {MAX_LTX_CANDIDATE_ROWS} 部，共 {len(ltx_candidate_rows)} 部待推。",
                                }
                            ],
                        }
                    )
                ltx_day_entries.append(("待推队列", cand_chips, cand_preview, cand_rows))

            ltx_day_groups = self._group_records_by_day(ltx_history_rows, self._ltx_record_time)
            for day_str, recs in ltx_day_groups[:MAX_DAILY_GROUPS]:
                day_counts: Dict[str, int] = {}
                for r in recs:
                    st_k = str(r.get("status") or "")
                    day_counts[st_k] = day_counts.get(st_k, 0) + 1
                day_chips = self._build_ltx_stat_chips(day_counts, dry_run=False)
                ltx_preview = self._format_day_code_preview(
                    [str(r.get("code") or "").strip() for r in recs if r.get("code")]
                )
                day_rows = [_render_ltx_row(rec) for rec in recs]
                ltx_day_entries.append((day_str, day_chips, ltx_preview, day_rows))

            fallback_row = ltx_history_rows[0] if ltx_history_rows else (ltx_candidate_rows[0] if ltx_candidate_rows else None)
            ltx_latest = self._short_time(
                last_ltx.get("time") or (self._ltx_record_time(fallback_row) if fallback_row else "")
            )
            history_panels.append(
                self._build_daily_history_panel(
                    title="LTX 破解洗版",
                    chips=ltx_chips,
                    latest_time=ltx_latest,
                    headers=["时间", "番号", "演员", "洗版状态", "老片与说明"],
                    day_entries=ltx_day_entries,
                    empty_text="暂无 LTX 洗版队列记录",
                    total_days=len(ltx_day_groups),
                    shown_days=min(len(ltx_day_groups), MAX_DAILY_GROUPS),
                )
            )

        # 6. Direct 115 cloud upgrade dashboard (isolated from STRM audits)
        try:
            cu_section = self._build_cu_dashboard_section()
            if cu_section:
                sections.append(cu_section)
        except Exception as exc:
            logger.warning(f"[CloudAdultStrm] 云端洗版看板渲染异常：{exc}")

        if history_panels:
            sections.append(
                {
                    "component": "VRow",
                    "props": {"class": "mt-2"} if sections else {},
                    "content": [
                        {
                            "component": "VCol",
                            "props": {"cols": 12},
                            "content": [
                                {
                                    "component": "VExpansionPanels",
                                    "props": {"multiple": True, "variant": "accordion"},
                                    "content": history_panels,
                                }
                            ],
                        }
                    ],
                }
            )

        if not sections:
            return [
                {
                    "component": "div",
                    "text": "暂无运行数据，请先配置分区规则并保存（可在「媒体库健康巡检」页签勾选「立即巡检一次」初始化）。",
                    "props": {"class": "text-center pa-4"},
                }
            ]
        return sections

    def stop_service(self) -> None:
        if self._post_ltx_stop_event is not None:
            self._post_ltx_stop_event.set()
        if self._cu_stop_event is not None:
            self._cu_stop_event.set()
