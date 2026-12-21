"""CloudDrive2Notify — MoviePilot v2/v3 plugin for CloudDrive2 Webhook notifications & gRPC-Web monitoring."""
from __future__ import annotations

import posixpath
import threading
from collections import Counter, defaultdict
from datetime import datetime
from hmac import compare_digest
from typing import Any, Dict, List, Optional, Tuple

from apscheduler.triggers.cron import CronTrigger

from app import schemas
from app.core.config import settings
from app.plugins import _PluginBase
from app.schemas.types import MessageType

try:
    from app.schemas.types import NotificationChannel
except ImportError:  # pragma: no cover - fallback for minimal test stubs
    NotificationChannel = None  # type: ignore[assignment]

try:
    from app.schemas.message import NotificationBlock, NotificationContent
except ImportError:  # pragma: no cover - fallback for minimal test stubs
    NotificationBlock = None  # type: ignore[assignment]
    NotificationContent = None  # type: ignore[assignment]

from app.sdk.logging import logger

from .aggregator import FileEventAggregator
from .filter_engine import (
    DEFAULT_NOISE_PATTERNS,
    FilterConfig,
    denoise_batch,
    filter_incoming_events,
    parse_pattern_lines,
)
from .grpc_web import CD2GrpcWebClient, render_webhook_toml
from .models import (
    ACTION_LABELS,
    MAX_WEBHOOK_ITEMS,
    AggregatedFileBatch,
    CD2FileNotifyRequest,
    CD2MountNotifyRequest,
    HistoryRecord,
    NormalizedFileEvent,
    NormalizedMountEvent,
    current_timestamp,
    extract_date_part,
    normalize_file_item,
    normalize_mount_item,
)
from .monitor import CD2HealthMonitor, HealthCheckReport, MonitorConfig

NOTIFY_DIVIDER = "━━━━━━━━━━━━━━"
DEFAULT_MONITOR_CRON = "*/15 * * * *"
DEFAULT_EXCLUDE_SAMPLE = ""
PLUGIN_ID = "CloudDrive2Notify"

_LEVEL_COLORS: Dict[str, str] = {
    "success": "success",
    "info": "info",
    "warning": "warning",
    "error": "error",
}

_CATEGORY_META: Dict[str, Tuple[str, str]] = {
    "file": ("文件", "primary"),
    "mount": ("挂载", "warning"),
    "health": ("巡检", "error"),
}

_ACTION_ORDER: Tuple[str, ...] = ("create", "modify", "move", "rename", "move_rename", "delete", "other")


def _safe_int(value: Any, default: int, min_val: int, max_val: int) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return max(min_val, min(max_val, parsed))


def _common_parent_dir(events: List[NormalizedFileEvent]) -> str:
    dirs: List[str] = []
    for ev in events:
        for p in (ev.source_path, ev.dest_path):
            if p and p.startswith("/"):
                d = posixpath.dirname(p)
                if d and d != "/":
                    dirs.append(d)
    if len(dirs) < 2:
        return ""
    try:
        common = posixpath.commonpath(dirs)
    except ValueError:
        return ""
    if common in ("", "/"):
        return ""
    return common


def _format_action_counts(counts: Counter) -> str:
    parts: List[str] = []
    for act in _ACTION_ORDER:
        n = counts.get(act, 0)
        if n > 0:
            parts.append(f"{ACTION_LABELS.get(act, act)} {n}")
    for act, n in counts.items():
        if act not in _ACTION_ORDER and n > 0:
            parts.append(f"{ACTION_LABELS.get(act, act)} {n}")
    return " · ".join(parts) if parts else "无变动"


def _short_rel_path(path: str, base_prefix: str = "") -> str:
    if not path:
        return ""
    if base_prefix and base_prefix != "/" and path.startswith(base_prefix + "/"):
        return path[len(base_prefix) + 1 :]
    return path


_HEALTH_KIND_LABELS: Dict[str, str] = {
    "connectivity": "服务离线",
    "mount": "挂载掉线",
    "upload": "上传失败",
    "backup": "备份异常",
}

_SHORT_ACTION_LABELS: Dict[str, str] = {
    "create": "新增",
    "modify": "修改",
    "delete": "删除",
    "move": "移动",
    "rename": "改名",
    "move_rename": "移改",
    "other": "变更",
}


def _format_health_alerts(
    alerts: List[Dict[str, Any]],
    checked_at: str,
) -> Tuple[str, str, List[Tuple[Optional[str], Optional[str]]], List[str]]:
    """Build concise, grouped, duplicate-free health alert text + rich blocks + full history lines."""
    total = len(alerts)
    title = f"【CloudDrive2 告警】发现 {total} 项异常"

    lines: List[str] = [NOTIFY_DIVIDER]
    blocks: List[Tuple[Optional[str], Optional[str]]] = []
    history_details: List[str] = []

    # Group upload alerts by identical reason to avoid repeating long reasons & paths
    upload_groups: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    other_alerts: List[Dict[str, Any]] = []
    for a in alerts:
        kind = str(a.get("kind") or "health")
        full_p = str(a.get("full_path") or a.get("target") or "")
        reason = str(a.get("reason") or a.get("detail") or "未知异常").strip()
        occ = str(a.get("occurred_at") or "").strip()
        kind_label = _HEALTH_KIND_LABELS.get(kind, "巡检异常")
        ts_suffix = f"（{occ}）" if occ else ""
        history_details.append(f"{kind_label}：{full_p or a.get('title', '')}｜{reason}{ts_suffix}")

        if kind == "upload":
            upload_groups[reason].append(a)
        else:
            other_alerts.append(a)

    for a in other_alerts:
        kind = str(a.get("kind") or "health")
        kind_label = _HEALTH_KIND_LABELS.get(kind, "巡检异常")
        target = str(a.get("target") or a.get("full_path") or "").strip()
        reason = str(a.get("reason") or a.get("detail") or "未知异常").strip()
        occ = str(a.get("occurred_at") or "").strip()
        ts_suffix = f"（{occ}）" if occ else ""
        if target:
            entry = f"{kind_label}：{target}｜{reason}{ts_suffix}"
        else:
            entry = f"{kind_label}：{reason}{ts_suffix}"
        lines.append(f"• {entry}")
        blocks.append((kind_label, f"{target}｜{reason}{ts_suffix}" if target else f"{reason}{ts_suffix}"))

    for reason, items in upload_groups.items():
        if len(items) == 1:
            it = items[0]
            target = str(it.get("target") or it.get("full_path") or "未知文件")
            lines.append(f"• 上传失败：{target}｜{reason}")
            blocks.append(("上传失败", f"{target}｜{reason}"))
        else:
            shown = items[:5]
            omitted = len(items) - len(shown)
            group_lines = [f"• 上传失败（{len(items)} 项）"]
            block_lines = []
            for it in shown:
                target = str(it.get("target") or it.get("full_path") or "未知文件")
                group_lines.append(f"  - {target}")
                block_lines.append(f"• {target}")
            if omitted > 0:
                more = f"…其余 {omitted} 个文件（详见看板）"
                group_lines.append(f"  - {more}")
                block_lines.append(more)
            group_lines.append(f"  原因：{reason}")
            block_lines.append(f"原因：{reason}")
            lines.extend(group_lines)
            blocks.append((f"上传失败（{len(items)} 项）", "\n".join(block_lines)))

    lines.append(NOTIFY_DIVIDER)
    lines.append(f"时间：{checked_at}")
    return title, "\n".join(lines), blocks, history_details


class CloudDrive2Notify(_PluginBase):
    """CloudDrive2 通知管家：Webhook 降噪聚合 + 零依赖 gRPC-Web 同步与健康巡检。"""

    plugin_name = "CloudDrive2通知管家"
    plugin_desc = (
        "CloudDrive2 全能通知与健康监控插件：支持 Webhook 文件/挂载实时通知、"
        "路径黑白名单与智能降噪（瞬态抵消/重复文件假改名抑制）、双阈值防抖汇总、"
        "零依赖 gRPC-Web 一键同步 webhook.toml 及挂载/上传/备份主动巡检，"
        "支持独立定向渠道与双轨富文本排版。"
    )
    plugin_icon = "https://raw.githubusercontent.com/ZACKLZ/MoviePilot-Plugins/main/icons/CloudDrive2Notify.png"
    plugin_version = "1.0.1"
    plugin_author = "ZACKLZ"
    author_url = "https://github.com/ZACKLZ"
    plugin_config_prefix = "clouddrive2notify_"
    plugin_order = 27
    auth_level = 1

    # Core switches & notification settings
    _enabled: bool = False
    _notify: bool = True
    _webhook_secret: str = ""
    _notify_channel: str = ""
    _notify_mtype: str = "Manual"
    _alert_notify_channel: str = ""
    _alert_notify_mtype: str = ""

    # Aggregation & display
    _aggregate_notify: bool = True
    _aggregate_wait: int = 20
    _aggregate_max_wait: int = 120
    _aggregate_max_items: int = 100
    _detail_limit: int = 10
    _show_file_name: bool = True
    _history_limit: int = 200

    # Action filters & denoising
    _notify_create: bool = True
    _notify_modify: bool = True
    _notify_delete: bool = True
    _notify_move: bool = True
    _notify_rename: bool = True
    _notify_other: bool = True
    _include_paths: str = ""
    _exclude_paths: str = DEFAULT_EXCLUDE_SAMPLE
    _ignore_default_noise: bool = True
    _suppress_duplicate_rename: bool = True
    _cancel_transient_create_delete: bool = True

    # CD2 gRPC-Web connection & webhook sync
    _cd2_url: str = ""
    _cd2_api_token: str = ""
    _cd2_proxy: str = ""
    _mp_base_url: str = "http://192.168.1.100:3000"
    _webhook_file_name: str = "webhook.toml"
    _sync_file_watcher: bool = True
    _sync_mount_watcher: bool = True

    # Proactive health monitor
    _monitor_enabled: bool = False
    _monitor_cron: str = DEFAULT_MONITOR_CRON
    _check_connectivity: bool = True
    _check_mounts: bool = True
    _check_uploads: bool = True
    _check_backups: bool = True
    _connectivity_fail_threshold: int = 2
    _alert_cooldown_minutes: int = 60

    # Internal runtime objects
    _aggregator: Optional[FileEventAggregator] = None
    _state_lock: Optional[threading.Lock] = None
    _monitor_lock: Optional[threading.Lock] = None
    _stop_event: Optional[threading.Event] = None
    _history_cache: Optional[List[Dict[str, Any]]] = None

    def _ensure_locks(self) -> None:
        if self._state_lock is None:
            self._state_lock = threading.Lock()
        if self._monitor_lock is None:
            self._monitor_lock = threading.Lock()
        if self._stop_event is None:
            self._stop_event = threading.Event()

    def _ensure_aggregator(self) -> FileEventAggregator:
        self._ensure_locks()
        if self._aggregator is None:
            self._aggregator = FileEventAggregator(
                on_flush=self._handle_flushed_file_batch,
                wait_seconds=self._aggregate_wait,
                max_wait_seconds=self._aggregate_max_wait,
                max_items=self._aggregate_max_items,
            )
        else:
            self._aggregator.update_policy(
                wait_seconds=self._aggregate_wait,
                max_wait_seconds=self._aggregate_max_wait,
                max_items=self._aggregate_max_items,
            )
        return self._aggregator

    def _filter_config(self) -> FilterConfig:
        return FilterConfig(
            notify_create=self._notify_create,
            notify_modify=self._notify_modify,
            notify_delete=self._notify_delete,
            notify_move=self._notify_move,
            notify_rename=self._notify_rename,
            notify_other=self._notify_other,
            include_patterns=parse_pattern_lines(self._include_paths),
            exclude_patterns=parse_pattern_lines(self._exclude_paths),
            ignore_default_noise=self._ignore_default_noise,
            suppress_duplicate_rename=self._suppress_duplicate_rename,
            cancel_transient_create_delete=self._cancel_transient_create_delete,
        )

    def _monitor_config(self) -> MonitorConfig:
        return MonitorConfig(
            check_connectivity=self._check_connectivity,
            check_mounts=self._check_mounts,
            check_uploads=self._check_uploads,
            check_backups=self._check_backups,
            alert_cooldown_minutes=self._alert_cooldown_minutes,
            connectivity_fail_threshold=self._connectivity_fail_threshold,
        )

    def init_plugin(self, config: Optional[dict] = None) -> None:
        config = dict(config or {})
        self._ensure_locks()
        if self._stop_event is not None:
            self._stop_event.clear()

        self._enabled = bool(config.get("enabled", False))
        self._notify = bool(config.get("notify", True))
        self._webhook_secret = str(config.get("webhook_secret") or "").strip()
        self._notify_channel = str(config.get("notify_channel") or "").strip()
        self._notify_mtype = str(config.get("notify_mtype") or "Manual").strip() or "Manual"
        self._alert_notify_channel = str(config.get("alert_notify_channel") or "").strip()
        self._alert_notify_mtype = str(config.get("alert_notify_mtype") or "").strip()

        self._aggregate_notify = bool(config.get("aggregate_notify", True))
        self._aggregate_wait = _safe_int(config.get("aggregate_wait"), 20, 1, 600)
        self._aggregate_max_wait = _safe_int(config.get("aggregate_max_wait"), 120, self._aggregate_wait, 1800)
        self._aggregate_max_items = _safe_int(config.get("aggregate_max_items"), 100, 1, 1000)
        self._detail_limit = _safe_int(config.get("detail_limit"), 10, 0, 100)
        self._show_file_name = bool(config.get("show_file_name", True))
        self._history_limit = _safe_int(config.get("history_limit"), 200, 0, 1000)

        self._notify_create = bool(config.get("notify_create", True))
        self._notify_modify = bool(config.get("notify_modify", True))
        self._notify_delete = bool(config.get("notify_delete", True))
        self._notify_move = bool(config.get("notify_move", True))
        self._notify_rename = bool(config.get("notify_rename", True))
        self._notify_other = bool(config.get("notify_other", True))
        self._include_paths = str(config.get("include_paths") or "")
        self._exclude_paths = str(config.get("exclude_paths") or "")
        self._ignore_default_noise = bool(config.get("ignore_default_noise", True))
        self._suppress_duplicate_rename = bool(config.get("suppress_duplicate_rename", True))
        self._cancel_transient_create_delete = bool(config.get("cancel_transient_create_delete", True))

        self._cd2_url = str(config.get("cd2_url") or "").strip().rstrip("/")
        self._cd2_api_token = str(config.get("cd2_api_token") or "").strip()
        self._cd2_proxy = str(config.get("cd2_proxy") or "").strip()
        self._mp_base_url = str(config.get("mp_base_url") or "http://192.168.1.100:3000").strip().rstrip("/")
        self._webhook_file_name = str(config.get("webhook_file_name") or "webhook.toml").strip() or "webhook.toml"
        self._sync_file_watcher = bool(config.get("sync_file_watcher", True))
        self._sync_mount_watcher = bool(config.get("sync_mount_watcher", True))

        self._monitor_enabled = bool(config.get("monitor_enabled", False))
        self._monitor_cron = str(config.get("monitor_cron") or DEFAULT_MONITOR_CRON).strip() or DEFAULT_MONITOR_CRON
        self._check_connectivity = bool(config.get("check_connectivity", True))
        self._check_mounts = bool(config.get("check_mounts", True))
        self._check_uploads = bool(config.get("check_uploads", True))
        self._check_backups = bool(config.get("check_backups", True))
        self._connectivity_fail_threshold = _safe_int(config.get("connectivity_fail_threshold"), 2, 1, 10)
        self._alert_cooldown_minutes = _safe_int(config.get("alert_cooldown_minutes"), 60, 5, 1440)

        # Keep existing aggregator buffer intact when saving/updating config
        self._ensure_aggregator()

        test_notify = bool(config.get("test_notify", False))
        clear_history = bool(config.get("clear_history", False))
        sync_webhook_now = bool(config.get("sync_webhook_now", False))
        run_monitor_now = bool(config.get("run_monitor_now", False))

        if test_notify or clear_history or sync_webhook_now or run_monitor_now:
            config["test_notify"] = False
            config["clear_history"] = False
            config["sync_webhook_now"] = False
            config["run_monitor_now"] = False
            self.update_config(config)

        if clear_history:
            self._clear_all_history()

        if test_notify:
            threading.Thread(target=self._send_test_notify, daemon=True).start()

        if sync_webhook_now:
            threading.Thread(target=self.sync_webhook_to_cd2, daemon=True).start()

        if run_monitor_now:
            threading.Thread(
                target=self.run_health_check,
                kwargs={"is_manual": True},
                daemon=True,
            ).start()

    def get_state(self) -> bool:
        return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def get_api(self) -> List[Dict[str, Any]]:
        return [
            {
                "path": "/file_notify",
                "endpoint": self.file_notify,
                "methods": ["POST"],
                "summary": "CloudDrive2 文件变动通知",
                "description": "接收 CloudDrive2 file_system_watcher webhook，经路径过滤、智能降噪与防抖汇总后推送",
            },
            {
                "path": "/mount_notify",
                "endpoint": self.mount_notify,
                "methods": ["POST"],
                "summary": "CloudDrive2 挂载状态通知",
                "description": "接收 CloudDrive2 mount_point_watcher webhook 并实时推送挂载/卸载告警",
            },
        ]

    def get_service(self) -> List[Dict[str, Any]]:
        if not self._enabled or not self._monitor_enabled:
            return []
        if not self._cd2_url:
            return []
        try:
            trigger = CronTrigger.from_crontab(self._monitor_cron)
        except Exception as exc:
            logger.warning(f"[{PLUGIN_ID}] 巡检 Cron 无效 '{self._monitor_cron}' ({exc})，回退默认 {DEFAULT_MONITOR_CRON}")
            trigger = CronTrigger.from_crontab(DEFAULT_MONITOR_CRON)
        return [
            {
                "id": f"{PLUGIN_ID}_health_check",
                "name": "CloudDrive2 · 主动健康巡检",
                "trigger": trigger,
                "func": self.run_health_check,
                "kwargs": {"is_manual": False},
            }
        ]

    def stop_service(self) -> None:
        if self._stop_event is not None:
            self._stop_event.set()
        if self._aggregator is not None:
            try:
                self._aggregator.flush_now()
            except Exception as exc:
                logger.warning(f"[{PLUGIN_ID}] 停止服务时刷出待汇总批次失败: {exc}")

    # ------------------------------------------------------------------
    # Authentication & persistence helpers
    # ------------------------------------------------------------------
    def _expected_apikey(self) -> str:
        if self._webhook_secret:
            return self._webhook_secret
        return str(getattr(settings, "API_TOKEN", "") or "").strip()

    def _verify_apikey(self, apikey: str) -> bool:
        expected = self._expected_apikey()
        incoming = str(apikey or "").strip()
        if not expected or not incoming:
            return False
        return compare_digest(incoming.encode("utf-8"), expected.encode("utf-8"))

    def _load_history(self) -> List[Dict[str, Any]]:
        self._ensure_locks()
        with self._state_lock:  # type: ignore[union-attr]
            if self._history_cache is not None:
                return list(self._history_cache)
            data = self.get_data("history")
            if isinstance(data, list):
                self._history_cache = [x for x in data if isinstance(x, dict)]
            else:
                self._history_cache = []
            return list(self._history_cache)

    def _append_history(self, record: HistoryRecord) -> None:
        self._bump_daily_stats(
            date=record.date,
            pushed_events=record.count if record.category == "file" else 0,
            suppressed=record.suppressed_count,
            alerts=1 if record.level == "error" else 0,
        )
        if self._history_limit <= 0:
            return
        self._ensure_locks()
        with self._state_lock:  # type: ignore[union-attr]
            if self._history_cache is None:
                raw = self.get_data("history")
                self._history_cache = [x for x in raw if isinstance(x, dict)] if isinstance(raw, list) else []
            self._history_cache.insert(0, record.to_dict())
            self._history_cache = self._history_cache[: self._history_limit]
            self.save_data("history", self._history_cache)

    def _bump_daily_stats(
        self,
        date: str = "",
        received_events: int = 0,
        pushed_events: int = 0,
        suppressed: int = 0,
        alerts: int = 0,
    ) -> None:
        self._ensure_locks()
        day = date or datetime.now().strftime("%Y-%m-%d")
        with self._state_lock:  # type: ignore[union-attr]
            stats = self.get_data("daily_stats")
            if not isinstance(stats, dict):
                stats = {}
            entry = stats.get(day)
            if not isinstance(entry, dict):
                entry = {"received": 0, "pushed": 0, "suppressed": 0, "alerts": 0}
            entry["received"] = int(entry.get("received") or 0) + received_events
            entry["pushed"] = int(entry.get("pushed") or 0) + pushed_events
            entry["suppressed"] = int(entry.get("suppressed") or 0) + suppressed
            entry["alerts"] = int(entry.get("alerts") or 0) + alerts
            stats[day] = entry
            # Keep last 30 days of stats
            keys = sorted(stats.keys(), reverse=True)[:30]
            trimmed = {k: stats[k] for k in keys}
            self.save_data("daily_stats", trimmed)

    def _clear_all_history(self) -> None:
        self._ensure_locks()
        with self._state_lock:  # type: ignore[union-attr]
            self._history_cache = []
            self.save_data("history", [])
            self.save_data("daily_stats", {})
        logger.info(f"[{PLUGIN_ID}] 已清空事件历史与统计数据")

    # ------------------------------------------------------------------
    # Dual-track notification helpers (plain text + MP v3 NotificationContent)
    # ------------------------------------------------------------------
    def _resolve_channel(self, channel_name: str):
        name = str(channel_name or "").strip()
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
        logger.warning(f"[{PLUGIN_ID}] 未知通知渠道 '{name}'，将回退全局路由")
        return None

    def _resolve_mtype(self, mtype_name: str):
        name = str(mtype_name or "Manual").strip() or "Manual"
        mt = getattr(MessageType, name, None)
        if mt is not None:
            return mt
        return getattr(MessageType, "Manual", getattr(MessageType, "Plugin", None))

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
        is_alert: bool = False,
    ) -> bool:
        if not self._notify:
            return True
        ch_name = (self._alert_notify_channel if is_alert and self._alert_notify_channel else self._notify_channel)
        mt_name = (self._alert_notify_mtype if is_alert and self._alert_notify_mtype else self._notify_mtype)
        try:
            kwargs: Dict[str, Any] = {
                "mtype": self._resolve_mtype(mt_name),
                "title": title,
                "text": text,
            }
            channel = self._resolve_channel(ch_name)
            if channel is not None:
                kwargs["channel"] = channel
            rich = self._build_rich_content(title, blocks)
            if rich is not None:
                kwargs["rich_content"] = rich
            ret = self.post_message(**kwargs)
            if ret is False:
                logger.warning(f"[{PLUGIN_ID}] 通知通道返回发送失败: {title}")
                return False
            return True
        except Exception as exc:
            logger.warning(f"[{PLUGIN_ID}] 发送通知异常: {exc}")
            return False

    def _send_test_notify(self) -> None:
        now = current_timestamp()
        title = "【CloudDrive2 通知管家】测试通知"
        lines = [
            NOTIFY_DIVIDER,
            "• 链路状态：Webhook 与消息通道连通正常",
            f"• 汇总策略：{'已开启' if self._aggregate_notify else '实时推送'}（静默 {self._aggregate_wait}s / 上限 {self._aggregate_max_wait}s）",
            f"• 智能降噪：假改名抑制 {'开' if self._suppress_duplicate_rename else '关'} · 瞬态抵消 {'开' if self._cancel_transient_create_delete else '关'}",
            NOTIFY_DIVIDER,
            f"时间：{now}",
        ]
        blocks = [
            ("链路状态", "Webhook 与消息通道连通正常"),
            ("汇总策略", f"{'已开启' if self._aggregate_notify else '实时推送'}（静默 {self._aggregate_wait}s / 上限 {self._aggregate_max_wait}s）"),
            ("智能降噪", f"假改名抑制 {'开' if self._suppress_duplicate_rename else '关'} · 瞬态抵消 {'开' if self._cancel_transient_create_delete else '关'}"),
        ]
        ok = self._send_notify(title, "\n".join(lines), blocks=blocks, is_alert=False)
        logger.info(f"[{PLUGIN_ID}] 测试通知发送结果: {'成功' if ok else '失败'}")

    # ------------------------------------------------------------------
    # Formatting helpers
    # ------------------------------------------------------------------
    def _format_file_batch(
        self,
        kept_events: List[NormalizedFileEvent],
        batch: AggregatedFileBatch,
        suppressed_dup: int,
        suppressed_transient: int,
    ) -> Tuple[str, str, List[Tuple[Optional[str], Optional[str]]], HistoryRecord]:
        counts = Counter(ev.action for ev in kept_events)
        summary = _format_action_counts(counts)
        total = len(kept_events)
        total_suppressed = batch.suppressed_noise_count + suppressed_dup + suppressed_transient

        if total == 1:
            ev = kept_events[0]
            title = f"【CloudDrive2】{ev.action_label}{ev.target_label}"
        else:
            title = f"【CloudDrive2】文件变动 {total} 项（{summary}）"

        common_dir = _common_parent_dir(kept_events)
        full_details = [ev.format_detail() for ev in kept_events]

        uniform_files = len(counts) == 1 and all(not ev.is_dir for ev in kept_events)
        compact_details: List[str] = []
        for ev in kept_events:
            src = _short_rel_path(ev.source_path, common_dir)
            dst = _short_rel_path(ev.dest_path, common_dir)
            if ev.action in ("move", "rename", "move_rename") and src and dst:
                body = f"{src} → {dst}"
            else:
                body = dst or src or "未知路径"
            if uniform_files:
                compact_details.append(body)
            else:
                act_tag = _SHORT_ACTION_LABELS.get(ev.action, "变更")
                dir_tag = "·目录" if ev.is_dir else ""
                compact_details.append(f"[{act_tag}{dir_tag}] {body}")

        limit = self._detail_limit
        shown = compact_details if limit <= 0 else compact_details[:limit]
        omitted = max(0, len(compact_details) - len(shown))

        lines: List[str] = [NOTIFY_DIVIDER]
        blocks: List[Tuple[Optional[str], Optional[str]]] = []

        if self._show_file_name:
            if common_dir:
                lines.append(f"目录：{common_dir}")
                blocks.append(("所在目录", common_dir))
            for item in shown:
                lines.append(f"• {item}")
            detail_block_lines = list(shown)
            if omitted > 0:
                more_tip = f"…其余 {omitted} 项详见看板"
                lines.append(f"• {more_tip}")
                detail_block_lines.append(more_tip)
            blocks.append(("变更明细", "\n".join(detail_block_lines)))
        else:
            lines.append("• 已隐藏路径明细（详见插件看板）")
            blocks.append(("变更明细", "已隐藏路径明细（详见插件看板）"))

        sup_parts: List[str] = []
        if batch.suppressed_noise_count > 0:
            sup_parts.append(f"噪声 {batch.suppressed_noise_count}")
        if suppressed_dup > 0:
            sup_parts.append(f"假改名 {suppressed_dup}")
        if suppressed_transient > 0:
            sup_parts.append(f"瞬态 {suppressed_transient}")
        if batch.truncated_count > 0:
            sup_parts.append(f"截断 {batch.truncated_count}")
        if sup_parts:
            sup_txt = " · ".join(sup_parts)
            lines.append(f"降噪：{sup_txt}")
            blocks.append(("智能降噪", sup_txt))

        footer_ts = batch.last_event_time or current_timestamp()
        lines.append(NOTIFY_DIVIDER)
        if batch.first_event_time and batch.first_event_time != footer_ts:
            lines.append(f"时段：{batch.first_event_time} ~ {footer_ts}")
        else:
            lines.append(f"时间：{footer_ts}")
        if batch.device_name:
            lines.append(f"设备：{batch.device_name}")

        record = HistoryRecord.create(
            category="file",
            action_summary=summary,
            count=total,
            title=title,
            details=full_details,
            suppressed_count=total_suppressed,
            level="info",
            timestamp=footer_ts,
        )
        return title, "\n".join(lines), blocks, record

    def _format_mount_events(
        self,
        events: List[NormalizedMountEvent],
        device_name: str = "",
        event_time: str = "",
    ) -> Tuple[str, str, List[Tuple[Optional[str], Optional[str]]], HistoryRecord, bool]:
        has_alert = any(ev.is_alert for ev in events)
        counts = Counter(ev.action for ev in events)
        summary = " · ".join(f"{ACTION_LABELS.get(k, '变更')} {v}" for k, v in counts.items())
        if len(events) == 1:
            ev = events[0]
            prefix = "【CloudDrive2 告警】" if ev.is_alert else "【CloudDrive2 挂载】"
            title = f"{prefix}{ev.action_label}：{ev.mount_point or '未知挂载点'}"
        else:
            prefix = "【CloudDrive2 告警】" if has_alert else "【CloudDrive2 挂载】"
            title = f"{prefix}挂载变更 {len(events)} 项（{summary}）"

        details = [ev.format_detail() for ev in events]
        lines = [NOTIFY_DIVIDER, *(f"• {d}" for d in details), NOTIFY_DIVIDER]
        ts = event_time or current_timestamp()
        lines.append(f"时间：{ts}")
        if device_name:
            lines.append(f"设备：{device_name}")
        blocks: List[Tuple[Optional[str], Optional[str]]] = [
            ("状态摘要", summary),
            ("挂载详情", "\n".join(details)),
        ]
        record = HistoryRecord.create(
            category="mount",
            action_summary=summary,
            count=len(events),
            title=title,
            details=details,
            suppressed_count=0,
            level="error" if has_alert else "success",
            timestamp=ts,
        )
        return title, "\n".join(lines), blocks, record, has_alert

    # ------------------------------------------------------------------
    # Webhook endpoints
    # ------------------------------------------------------------------
    def _handle_flushed_file_batch(self, batch: AggregatedFileBatch) -> bool:
        cfg = self._filter_config()
        kept, stats = denoise_batch(batch.events, cfg)
        sup_dup = stats.suppressed_duplicate_rename
        sup_trans = stats.suppressed_transient
        total_sup = batch.suppressed_noise_count + sup_dup + sup_trans

        if not kept:
            if total_sup > 0:
                self._bump_daily_stats(
                    date=extract_date_part(batch.last_event_time),
                    suppressed=total_sup,
                )
                logger.info(
                    f"[{PLUGIN_ID}] 批次已全被降噪/过滤静默："
                    f"噪声 {batch.suppressed_noise_count} / 假改名 {sup_dup} / 瞬态 {sup_trans} / 动作过滤 {stats.filtered_action}"
                )
            return True

        title, text, blocks, record = self._format_file_batch(kept, batch, sup_dup, sup_trans)
        self._append_history(record)
        logger.info(f"[{PLUGIN_ID}] 推送文件变动通知：{title}")
        return self._send_notify(title, text, blocks=blocks, is_alert=False)

    def file_notify(self, apikey: str = "", request: Optional[CD2FileNotifyRequest] = None) -> schemas.Response:
        if not self._verify_apikey(apikey):
            return schemas.Response(success=False, message="API 密钥错误")
        if not self._enabled:
            return schemas.Response(success=False, message="插件未启用")
        if request is None:
            return schemas.Response(success=False, message="请求体为空")

        raw_items = list(request.data or [])
        if not raw_items:
            return schemas.Response(success=True, message="无文件变更数据，已忽略")

        truncated = max(0, len(raw_items) - MAX_WEBHOOK_ITEMS)
        if truncated:
            raw_items = raw_items[:MAX_WEBHOOK_ITEMS]

        event_time = str(request.event_time or request.send_time or current_timestamp()).strip()
        normalized = [normalize_file_item(item, event_time=event_time) for item in raw_items]
        self._bump_daily_stats(date=extract_date_part(event_time), received_events=len(normalized))

        passed, noise_cnt = filter_incoming_events(normalized, self._filter_config())
        meta = {
            "device_name": str(request.device_name or "").strip(),
            "user_name": str(request.user_name or "").strip(),
            "version": str(request.version or "").strip(),
            "event_time": event_time,
        }

        if not passed:
            if noise_cnt > 0:
                self._bump_daily_stats(date=extract_date_part(event_time), suppressed=noise_cnt)
            return schemas.Response(
                success=True,
                message=f"事件已被路径规则或噪声策略静默（共 {noise_cnt} 项）",
            )

        if self._aggregate_notify:
            agg = self._ensure_aggregator()
            agg.add(passed, meta=meta, suppressed_noise=noise_cnt, truncated=truncated)
            return schemas.Response(
                success=True,
                message=f"已加入防抖聚合队列（静默 {self._aggregate_wait}s / 上限 {self._aggregate_max_wait}s）",
            )

        batch = AggregatedFileBatch(
            events=passed,
            device_name=meta["device_name"],
            user_name=meta["user_name"],
            version=meta["version"],
            first_event_time=event_time,
            last_event_time=event_time,
            suppressed_noise_count=noise_cnt,
            truncated_count=truncated,
        )
        ok = self._handle_flushed_file_batch(batch)
        if not ok:
            return schemas.Response(success=False, message="通知渠道发送失败，请检查 MoviePilot 日志")
        return schemas.Response(success=True, message="发送成功")

    def mount_notify(self, apikey: str = "", request: Optional[CD2MountNotifyRequest] = None) -> schemas.Response:
        if not self._verify_apikey(apikey):
            return schemas.Response(success=False, message="API 密钥错误")
        if not self._enabled:
            return schemas.Response(success=False, message="插件未启用")
        if request is None:
            return schemas.Response(success=False, message="请求体为空")

        raw_items = list(request.data or [])
        if not raw_items:
            return schemas.Response(success=True, message="无挂载变更数据，已忽略")
        if len(raw_items) > MAX_WEBHOOK_ITEMS:
            raw_items = raw_items[:MAX_WEBHOOK_ITEMS]

        event_time = str(request.event_time or request.send_time or current_timestamp()).strip()
        normalized = [normalize_mount_item(item, event_time=event_time) for item in raw_items]
        device_name = str(request.device_name or "").strip()

        title, text, blocks, record, is_alert = self._format_mount_events(
            normalized,
            device_name=device_name,
            event_time=event_time,
        )
        self._append_history(record)
        logger.info(f"[{PLUGIN_ID}] 推送挂载事件通知：{title}")
        ok = self._send_notify(title, text, blocks=blocks, is_alert=is_alert)
        if not ok:
            return schemas.Response(success=False, message="通知渠道发送失败，请检查 MoviePilot 日志")
        return schemas.Response(success=True, message="发送成功")

    # ------------------------------------------------------------------
    # gRPC-Web webhook sync & proactive health monitoring
    # ------------------------------------------------------------------
    def _build_cd2_client(self) -> CD2GrpcWebClient:
        return CD2GrpcWebClient(
            base_url=self._cd2_url,
            api_token=self._cd2_api_token,
            proxy=self._cd2_proxy,
        )

    def sync_webhook_to_cd2(self) -> Tuple[bool, str]:
        now = current_timestamp()
        if not self._cd2_url:
            msg = "未配置 CloudDrive2 地址，无法执行一键同步"
            self.save_data("last_sync", {"ok": False, "message": msg, "time": now})
            return False, msg

        apikey = self._expected_apikey()
        if not apikey:
            msg = "未找到可用的 Webhook 密钥（请配置插件独立 Secret 或 MP 系统 API_TOKEN）"
            self.save_data("last_sync", {"ok": False, "message": msg, "time": now})
            return False, msg

        toml_text = render_webhook_toml(
            mp_base_url=self._mp_base_url,
            apikey=apikey,
            enable_file_watcher=self._sync_file_watcher,
            enable_mount_watcher=self._sync_mount_watcher,
            plugin_id=PLUGIN_ID,
        )
        try:
            client = self._build_cd2_client()
            ok, msg, _info = client.sync_webhook_config(self._webhook_file_name, toml_text)
        except Exception as exc:
            ok, msg = False, f"同步失败：{exc}"

        self.save_data(
            "last_sync",
            {
                "ok": ok,
                "message": msg,
                "file_name": self._webhook_file_name,
                "time": now,
            },
        )
        logger.info(f"[{PLUGIN_ID}] CD2 Webhook 同步结果：ok={ok} | {msg}")
        self._send_notify(
            title=f"【CloudDrive2】Webhook 同步{'成功' if ok else '失败'}",
            text=f"{NOTIFY_DIVIDER}\n• 目标文件：{self._webhook_file_name}\n• 回调地址：{self._mp_base_url}\n• 结果说明：{msg}\n{NOTIFY_DIVIDER}\n时间：{now}",
            blocks=[
                ("目标文件", self._webhook_file_name),
                ("回调地址", self._mp_base_url),
                ("结果说明", msg),
            ],
            is_alert=not ok,
        )
        return ok, msg

    def run_health_check(self, is_manual: bool = False) -> Optional[HealthCheckReport]:
        self._ensure_locks()
        if not self._cd2_url:
            if is_manual:
                logger.warning(f"[{PLUGIN_ID}] 未配置 CloudDrive2 地址，跳过手动巡检")
            return None
        if not self._monitor_lock.acquire(blocking=False):  # type: ignore[union-attr]
            logger.info(f"[{PLUGIN_ID}] 上一轮健康巡检仍在运行，跳过本次触发")
            return None

        try:
            prev_state = self.get_data("monitor_state")
            if not isinstance(prev_state, dict):
                prev_state = {}
            monitor = CD2HealthMonitor(self._build_cd2_client(), self._monitor_config())
            report = monitor.run(prev_state=prev_state)
            self.save_data("monitor_state", report.updated_state)

            if report.new_alerts:
                title, text, blocks, history_details = _format_health_alerts(
                    report.new_alerts,
                    report.checked_at,
                )
                self._append_history(
                    HistoryRecord.create(
                        category="health",
                        action_summary=f"异常 {len(report.new_alerts)} 项",
                        count=len(report.new_alerts),
                        title=title,
                        details=history_details,
                        level="error",
                        timestamp=report.checked_at,
                    )
                )
                self._send_notify(title, text, blocks=blocks, is_alert=True)

            if report.recoveries:
                rec_lines = [str(r.get("title") or "").strip() for r in report.recoveries if r.get("title")]
                title = f"【CloudDrive2 恢复】{len(rec_lines)} 项告警已恢复"
                text_lines = [
                    NOTIFY_DIVIDER,
                    *(f"• {line}" for line in rec_lines),
                    NOTIFY_DIVIDER,
                    f"时间：{report.checked_at}",
                ]
                blocks = [("恢复明细", "\n".join(rec_lines))]
                self._append_history(
                    HistoryRecord.create(
                        category="health",
                        action_summary=f"恢复 {len(report.recoveries)} 项",
                        count=len(report.recoveries),
                        title=title,
                        details=rec_lines,
                        level="success",
                        timestamp=report.checked_at,
                    )
                )
                self._send_notify(title, "\n".join(text_lines), blocks=blocks, is_alert=False)

            if is_manual and not report.new_alerts and not report.recoveries:
                ver = report.runtime_info.product_version if report.runtime_info else "-"
                summary_lines = [
                    f"CD2 状态：{'在线' if report.online else '离线'}（版本 {ver}）",
                    f"挂载点：{report.mount_online}/{report.mount_total} 在线",
                    f"上传失败：{report.upload_error_count} 项",
                    f"备份异常：{report.backup_error_count} 项",
                ]
                if not report.online and report.error_message:
                    summary_lines.append(f"探测错误：{report.error_message}")
                title = "【CloudDrive2 巡检】手动健康检查完成"
                self._send_notify(
                    title,
                    "\n".join([NOTIFY_DIVIDER, *(f"• {x}" for x in summary_lines), NOTIFY_DIVIDER, f"时间：{report.checked_at}"]),
                    blocks=[("巡检摘要", "\n".join(summary_lines))],
                    is_alert=not report.online or report.issue_count > 0,
                )
                self._append_history(
                    HistoryRecord.create(
                        category="health",
                        action_summary="巡检正常" if report.online and report.issue_count == 0 else f"当前异常 {report.issue_count} 项",
                        count=max(1, report.issue_count),
                        title=title,
                        details=summary_lines,
                        level="success" if report.online and report.issue_count == 0 else "warning",
                        timestamp=report.checked_at,
                    )
                )
            return report
        except Exception as exc:
            logger.error(f"[{PLUGIN_ID}] 健康巡检未捕获异常: {exc}")
            return None
        finally:
            self._monitor_lock.release()  # type: ignore[union-attr]

    # ------------------------------------------------------------------
    # MoviePilot Vuetify Configuration Form & Dashboard Page
    # ------------------------------------------------------------------
    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        channel_items = [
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
        alert_channel_items = [{"title": "同主通知渠道", "value": ""}, *channel_items[1:]]
        mtype_items = [
            {"title": "手动处理 (Manual)", "value": "Manual"},
            {"title": "插件 (Plugin)", "value": "Plugin"},
            {"title": "整理入库 (Organize)", "value": "Organize"},
            {"title": "媒体服务器 (MediaServer)", "value": "MediaServer"},
            {"title": "资源下载 (Download)", "value": "Download"},
            {"title": "其它 (Other)", "value": "Other"},
        ]
        alert_mtype_items = [{"title": "同主消息类型", "value": ""}, *mtype_items]

        preview_toml = render_webhook_toml(
            mp_base_url=self._mp_base_url,
            apikey="YOUR_API_TOKEN",
            enable_file_watcher=self._sync_file_watcher,
            enable_mount_watcher=self._sync_mount_watcher,
            plugin_id=PLUGIN_ID,
        )
        noise_hint = "、".join(DEFAULT_NOISE_PATTERNS)

        form = [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [{"component": "VSwitch", "props": {"model": "enabled", "label": "启用插件"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [{"component": "VSwitch", "props": {"model": "notify", "label": "开启消息推送"}}],
                            },
                        ],
                    },
                    {
                        "component": "VTabs",
                        "props": {"model": "_tabs", "color": "primary", "grow": True},
                        "content": [
                            {"component": "VTab", "props": {"value": "basic", "class": "text-none"}, "text": "基础与通知"},
                            {"component": "VTab", "props": {"value": "filter", "class": "text-none"}, "text": "过滤与降噪"},
                            {"component": "VTab", "props": {"value": "cd2", "class": "text-none"}, "text": "CD2 连接与同步"},
                            {"component": "VTab", "props": {"value": "monitor", "class": "text-none"}, "text": "主动巡检"},
                        ],
                    },
                    {"component": "VDivider", "props": {"class": "mb-2"}},
                    {
                        "component": "VWindow",
                        "props": {"model": "_tabs", "style": "overflow: visible;"},
                        "content": [
                            # Tab 1: Basic & Notification
                            {
                                "component": "VWindowItem",
                                "props": {"value": "basic", "class": "pt-4 px-1"},
                                "content": [
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-0 mb-2"},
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
                                                            "text": (
                                                                f"Webhook 回调接口：/api/v1/plugin/{PLUGIN_ID}/file_notify?apikey=密钥 "
                                                                f"与 /mount_notify?apikey=密钥（推荐在「CD2 连接与同步」页签一键下发并校验）。"
                                                            ),
                                                        },
                                                    }
                                                ],
                                            }
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 6},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "webhook_secret",
                                                            "label": "自定义 Webhook 密钥（可选）",
                                                            "type": "password",
                                                            "hint": "留空则默认校验 MoviePilot 系统 API_TOKEN",
                                                            "persistent-hint": True,
                                                        },
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 3},
                                                "content": [
                                                    {
                                                        "component": "VSelect",
                                                        "props": {
                                                            "model": "notify_channel",
                                                            "label": "主通知渠道",
                                                            "items": channel_items,
                                                        },
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 3},
                                                "content": [
                                                    {
                                                        "component": "VSelect",
                                                        "props": {
                                                            "model": "notify_mtype",
                                                            "label": "主消息类型",
                                                            "items": mtype_items,
                                                        },
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 6},
                                                "content": [
                                                    {
                                                        "component": "VSelect",
                                                        "props": {
                                                            "model": "alert_notify_channel",
                                                            "label": "告警通知渠道（挂载掉线/巡检异常）",
                                                            "items": alert_channel_items,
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
                                                            "model": "alert_notify_mtype",
                                                            "label": "告警消息类型",
                                                            "items": alert_mtype_items,
                                                        },
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 3},
                                                "content": [{"component": "VSwitch", "props": {"model": "aggregate_notify", "label": "启用防抖汇总"}}],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 3},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {"model": "aggregate_wait", "label": "静默等待（秒）", "type": "number"},
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 3},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {"model": "aggregate_max_wait", "label": "最大等待上限（秒）", "type": "number"},
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 3},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {"model": "aggregate_max_items", "label": "单批上限条数", "type": "number"},
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 4},
                                                "content": [{"component": "VSwitch", "props": {"model": "show_file_name", "label": "通知显示具体路径"}}],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 4},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {"model": "detail_limit", "label": "单条通知最多展示明细（0=不限）", "type": "number"},
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 4},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {"model": "history_limit", "label": "看板历史保留条数", "type": "number"},
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 6},
                                                "content": [{"component": "VSwitch", "props": {"model": "test_notify", "label": "发送一次测试通知（保存后自动复位）"}}],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 6},
                                                "content": [{"component": "VSwitch", "props": {"model": "clear_history", "label": "清空历史记录与统计（保存后自动复位）"}}],
                                            },
                                        ],
                                    },
                                ],
                            },
                            # Tab 2: Filter & Denoise
                            {
                                "component": "VWindowItem",
                                "props": {"value": "filter", "class": "pt-4 px-1"},
                                "content": [
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 6, "md": 2}, "content": [{"component": "VSwitch", "props": {"model": "notify_create", "label": "新增"}}]},
                                            {"component": "VCol", "props": {"cols": 6, "md": 2}, "content": [{"component": "VSwitch", "props": {"model": "notify_modify", "label": "修改"}}]},
                                            {"component": "VCol", "props": {"cols": 6, "md": 2}, "content": [{"component": "VSwitch", "props": {"model": "notify_move", "label": "移动"}}]},
                                            {"component": "VCol", "props": {"cols": 6, "md": 2}, "content": [{"component": "VSwitch", "props": {"model": "notify_rename", "label": "重命名"}}]},
                                            {"component": "VCol", "props": {"cols": 6, "md": 2}, "content": [{"component": "VSwitch", "props": {"model": "notify_delete", "label": "删除"}}]},
                                            {"component": "VCol", "props": {"cols": 6, "md": 2}, "content": [{"component": "VSwitch", "props": {"model": "notify_other", "label": "其他"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 6},
                                                "content": [
                                                    {
                                                        "component": "VTextarea",
                                                        "props": {
                                                            "model": "include_paths",
                                                            "label": "路径白名单（每行一条，留空不限制）",
                                                            "rows": 4,
                                                            "placeholder": "/cloud/media\n*.mkv",
                                                            "hint": "支持目录前缀、glob 通配符或 re: 正则；移动/重命名任一端命中即放行",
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
                                                        "component": "VTextarea",
                                                        "props": {
                                                            "model": "exclude_paths",
                                                            "label": "路径黑名单（每行一条，优先排除）",
                                                            "rows": 4,
                                                            "placeholder": "/cloud/temp\nre:/\\.cache/",
                                                            "hint": "支持 # 注释；移动/重命名需两端同时命中黑名单才会静默",
                                                            "persistent-hint": True,
                                                        },
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 4},
                                                "content": [
                                                    {
                                                        "component": "VSwitch",
                                                        "props": {
                                                            "model": "ignore_default_noise",
                                                            "label": "忽略默认瞬态噪声文件",
                                                            "hint": noise_hint,
                                                            "persistent-hint": True,
                                                        },
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 4},
                                                "content": [
                                                    {
                                                        "component": "VSwitch",
                                                        "props": {
                                                            "model": "suppress_duplicate_rename",
                                                            "label": "抑制重复文件成对假改名",
                                                            "hint": "自动识别并折叠 A ↔ A(1) 往返 rename 抖动",
                                                            "persistent-hint": True,
                                                        },
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 4},
                                                "content": [
                                                    {
                                                        "component": "VSwitch",
                                                        "props": {
                                                            "model": "cancel_transient_create_delete",
                                                            "label": "抵消同批「先增后删」",
                                                            "hint": "同一路径短时间内创建后立刻删除将自动抵消",
                                                            "persistent-hint": True,
                                                        },
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                ],
                            },
                            # Tab 3: CD2 gRPC-Web Connection & Sync
                            {
                                "component": "VWindowItem",
                                "props": {"value": "cd2", "class": "pt-4 px-1"},
                                "content": [
                                    {
                                        "component": "VRow",
                                        "props": {"class": "mt-0 mb-2"},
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
                                                            "text": "内置零依赖 gRPC-Web 客户端，无需安装 grpcio。填入 CD2 地址和 API Token 后，可一键写入并回读校验 webhook.toml（免重启 CD2），并解锁主动健康巡检。",
                                                        },
                                                    }
                                                ],
                                            }
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 5},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "cd2_url",
                                                            "label": "CloudDrive2 地址",
                                                            "placeholder": "http://192.168.1.100:19798",
                                                        },
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 4},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "cd2_api_token",
                                                            "label": "CD2 API Token（Bearer）",
                                                            "type": "password",
                                                        },
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 3},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "cd2_proxy",
                                                            "label": "可选代理",
                                                            "placeholder": "留空直连",
                                                        },
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 6},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "mp_base_url",
                                                            "label": "MoviePilot 局域网回调地址",
                                                            "placeholder": "http://192.168.1.100:3000",
                                                            "hint": "供 CD2 反向回调本插件使用，建议使用内网 IP:端口",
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
                                                            "model": "webhook_file_name",
                                                            "label": "目标 Webhook 文件名",
                                                            "placeholder": "webhook.toml",
                                                        },
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VSwitch", "props": {"model": "sync_file_watcher", "label": "启用文件变动 Watcher"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VSwitch", "props": {"model": "sync_mount_watcher", "label": "启用挂载点 Watcher"}}]},
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VSwitch", "props": {"model": "sync_webhook_now", "label": "一键同步到 CD2（自动复位）"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12},
                                                "content": [
                                                    {
                                                        "component": "VTextarea",
                                                        "props": {
                                                            "model": "_toml_preview",
                                                            "label": "webhook.toml 脱敏预览（手工配置参考）",
                                                            "rows": 8,
                                                            "readonly": True,
                                                        },
                                                    }
                                                ],
                                            }
                                        ],
                                    },
                                ],
                            },
                            # Tab 4: Proactive Health Monitor
                            {
                                "component": "VWindowItem",
                                "props": {"value": "monitor", "class": "pt-4 px-1"},
                                "content": [
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [{"component": "VSwitch", "props": {"model": "monitor_enabled", "label": "启用定时健康巡检"}}]},
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 4},
                                                "content": [
                                                    {
                                                        "component": "VCronField",
                                                        "props": {
                                                            "model": "monitor_cron",
                                                            "label": "巡检周期",
                                                            "placeholder": DEFAULT_MONITOR_CRON,
                                                        },
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 4},
                                                "content": [{"component": "VSwitch", "props": {"model": "run_monitor_now", "label": "立即巡检一次（自动复位）"}}],
                                            },
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {"component": "VCol", "props": {"cols": 6, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "check_connectivity", "label": "CD2 连通性"}}]},
                                            {"component": "VCol", "props": {"cols": 6, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "check_mounts", "label": "挂载点掉线"}}]},
                                            {"component": "VCol", "props": {"cols": 6, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "check_uploads", "label": "上传失败队列"}}]},
                                            {"component": "VCol", "props": {"cols": 6, "md": 3}, "content": [{"component": "VSwitch", "props": {"model": "check_backups", "label": "备份任务异常"}}]},
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 6},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "connectivity_fail_threshold",
                                                            "label": "连通性连续失败告警阈值（次）",
                                                            "type": "number",
                                                            "hint": "避免偶发抖动误报，恢复后自动推送恢复通知",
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
                                                            "model": "alert_cooldown_minutes",
                                                            "label": "同异常重复告警冷却（分钟）",
                                                            "type": "number",
                                                            "hint": "冷却期内相同故障保持静默，防止轰炸",
                                                            "persistent-hint": True,
                                                        },
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                ],
                            },
                        ],
                    },
                ],
            }
        ]

        defaults = {
            "_tabs": "basic",
            "_toml_preview": preview_toml,
            "enabled": False,
            "notify": True,
            "webhook_secret": "",
            "notify_channel": "",
            "notify_mtype": "Manual",
            "alert_notify_channel": "",
            "alert_notify_mtype": "",
            "aggregate_notify": True,
            "aggregate_wait": 20,
            "aggregate_max_wait": 120,
            "aggregate_max_items": 100,
            "detail_limit": 10,
            "show_file_name": True,
            "history_limit": 200,
            "notify_create": True,
            "notify_modify": True,
            "notify_delete": True,
            "notify_move": True,
            "notify_rename": True,
            "notify_other": True,
            "include_paths": "",
            "exclude_paths": "",
            "ignore_default_noise": True,
            "suppress_duplicate_rename": True,
            "cancel_transient_create_delete": True,
            "cd2_url": "",
            "cd2_api_token": "",
            "cd2_proxy": "",
            "mp_base_url": "http://192.168.1.100:3000",
            "webhook_file_name": "webhook.toml",
            "sync_file_watcher": True,
            "sync_mount_watcher": True,
            "monitor_enabled": False,
            "monitor_cron": DEFAULT_MONITOR_CRON,
            "check_connectivity": True,
            "check_mounts": True,
            "check_uploads": True,
            "check_backups": True,
            "connectivity_fail_threshold": 2,
            "alert_cooldown_minutes": 60,
            "test_notify": False,
            "clear_history": False,
            "sync_webhook_now": False,
            "run_monitor_now": False,
        }
        return form, defaults

    @staticmethod
    def _stat_card(label: str, value: str, color: str = "primary") -> dict:
        return {
            "component": "VCol",
            "props": {"cols": 6, "md": 3},
            "content": [
                {
                    "component": "VCard",
                    "props": {"variant": "tonal", "color": color, "class": "pa-3"},
                    "content": [
                        {"component": "div", "props": {"class": "text-caption text-medium-emphasis"}, "text": label},
                        {"component": "div", "props": {"class": "text-h6 font-weight-bold mt-1"}, "text": value},
                    ],
                }
            ],
        }

    def get_page(self) -> List[dict]:
        history = self._load_history()
        daily_stats = self.get_data("daily_stats")
        if not isinstance(daily_stats, dict):
            daily_stats = {}
        monitor_state = self.get_data("monitor_state")
        if not isinstance(monitor_state, dict):
            monitor_state = {}
        last_sync = self.get_data("last_sync")
        if not isinstance(last_sync, dict):
            last_sync = {}

        today = datetime.now().strftime("%Y-%m-%d")
        today_stat = daily_stats.get(today) if isinstance(daily_stats.get(today), dict) else {}
        summary = monitor_state.get("last_summary") if isinstance(monitor_state.get("last_summary"), dict) else {}
        active_alerts = monitor_state.get("active_alerts") if isinstance(monitor_state.get("active_alerts"), dict) else {}

        online_val = summary.get("online")
        if online_val is True:
            cd2_status_text = f"在线 {summary.get('product_version') or ''}".strip()
            cd2_color = "success"
        elif online_val is False:
            cd2_status_text = "离线/异常"
            cd2_color = "error"
        else:
            cd2_status_text = "未探测"
            cd2_color = "default"

        mount_text = (
            f"{summary.get('mount_online', 0)}/{summary.get('mount_total', 0)}"
            if summary.get("mount_total") is not None
            else "-"
        )
        today_pushed = int(today_stat.get("pushed") or 0)
        today_suppressed = int(today_stat.get("suppressed") or 0)
        issue_count = len(active_alerts)

        sections: List[dict] = []

        # Overview card
        header_chips: List[dict] = [
            {
                "component": "VChip",
                "props": {"size": "small", "color": cd2_color, "variant": "tonal", "class": "text-no-wrap"},
                "text": f"CD2：{cd2_status_text}",
            },
            {
                "component": "VChip",
                "props": {"size": "small", "color": "primary" if self._aggregate_notify else "info", "variant": "tonal"},
                "text": f"模式：{'防抖汇总' if self._aggregate_notify else '实时推送'}",
            },
        ]
        if last_sync:
            sync_ok = bool(last_sync.get("ok"))
            header_chips.append(
                {
                    "component": "VChip",
                    "props": {"size": "small", "color": "success" if sync_ok else "error", "variant": "outlined"},
                    "text": f"最近同步：{'成功' if sync_ok else '失败'}（{last_sync.get('time', '-')}）",
                }
            )
        if issue_count > 0:
            header_chips.append(
                {
                    "component": "VChip",
                    "props": {"size": "small", "color": "error", "variant": "elevated"},
                    "text": f"当前异常 {issue_count} 项",
                }
            )

        sections.append(
            {
                "component": "VCard",
                "props": {"variant": "outlined", "class": "mb-3"},
                "content": [
                    {
                        "component": "VCardTitle",
                        "props": {"class": "d-flex align-center flex-wrap ga-2 py-3"},
                        "content": header_chips,
                    },
                    {
                        "component": "VCardText",
                        "content": [
                            {
                                "component": "VRow",
                                "props": {"dense": True},
                                "content": [
                                    self._stat_card("挂载点在线", mount_text, "info"),
                                    self._stat_card("今日推送事件", f"{today_pushed} 项", "primary"),
                                    self._stat_card("今日智能降噪", f"{today_suppressed} 项", "success"),
                                    self._stat_card("活跃告警", f"{issue_count} 项", "error" if issue_count else "success"),
                                ],
                            },
                            {
                                "component": "div",
                                "props": {"class": "text-caption text-medium-emphasis mt-3"},
                                "text": f"最近巡检：{summary.get('checked_at') or '尚未运行'} ｜ 历史记录：{len(history)} 条",
                            },
                        ],
                    },
                ],
            }
        )

        # Active health alerts panel (if any)
        if active_alerts:
            alert_rows = [
                {
                    "component": "tr",
                    "content": [
                        {"component": "td", "props": {"class": "text-no-wrap"}, "content": [{"component": "VChip", "props": {"size": "x-small", "color": "error", "variant": "tonal"}, "text": str(a.get("kind") or "health")}]},
                        {"component": "td", "props": {"class": "text-body-2 font-weight-medium"}, "text": str(a.get("title") or fp)},
                        {"component": "td", "props": {"class": "text-caption"}, "text": str(a.get("detail") or "")},
                    ],
                }
                for fp, a in active_alerts.items()
                if isinstance(a, dict)
            ]
            sections.append(
                {
                    "component": "VExpansionPanels",
                    "props": {"multiple": True, "variant": "accordion", "class": "mb-3"},
                    "content": [
                        {
                            "component": "VExpansionPanel",
                            "content": [
                                {
                                    "component": "VExpansionPanelTitle",
                                    "content": [
                                        {"component": "span", "props": {"class": "text-subtitle-2 font-weight-bold text-error"}, "text": f"当前活跃健康告警（{len(alert_rows)}）"},
                                    ],
                                },
                                {
                                    "component": "VExpansionPanelText",
                                    "content": [
                                        {
                                            "component": "VTable",
                                            "props": {"density": "compact", "hover": True},
                                            "content": [
                                                {"component": "thead", "content": [{"component": "tr", "content": [{"component": "th", "text": t} for t in ("类型", "标题", "详情")]}]},
                                                {"component": "tbody", "content": alert_rows},
                                            ],
                                        }
                                    ],
                                },
                            ],
                        }
                    ],
                }
            )

        if not history:
            sections.append(
                {
                    "component": "VAlert",
                    "props": {
                        "type": "info",
                        "variant": "tonal",
                        "text": "暂无 CloudDrive2 通知记录。配置 Webhook 或触发一次主动巡检后，这里将按日折叠展示事件与降噪明细。",
                    },
                }
            )
            return sections

        # Group history records by YYYY-MM-DD descending
        grouped: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        for rec in history:
            d = str(rec.get("date") or extract_date_part(str(rec.get("timestamp") or "")))
            grouped[d].append(rec)

        day_panels: List[dict] = []
        for day in sorted(grouped.keys(), reverse=True):
            items = grouped[day]
            day_events = sum(int(x.get("count") or 0) for x in items)
            day_sup = sum(int(x.get("suppressed_count") or 0) for x in items)
            day_err = sum(1 for x in items if x.get("level") == "error")

            title_chips = [
                {"component": "span", "props": {"class": "text-subtitle-2 font-weight-bold"}, "text": day},
                {"component": "VChip", "props": {"size": "x-small", "color": "primary", "variant": "tonal"}, "text": f"{len(items)} 批 / {day_events} 项"},
            ]
            if day_sup > 0:
                title_chips.append({"component": "VChip", "props": {"size": "x-small", "color": "success", "variant": "tonal"}, "text": f"降噪 {day_sup}"})
            if day_err > 0:
                title_chips.append({"component": "VChip", "props": {"size": "x-small", "color": "error", "variant": "tonal"}, "text": f"告警 {day_err}"})

            rows: List[dict] = []
            for rec in items:
                ts = str(rec.get("timestamp") or "")
                hhmmss = ts[11:19] if len(ts) >= 19 else ts
                cat = str(rec.get("category") or "file")
                cat_label, cat_color = _CATEGORY_META.get(cat, (cat, "default"))
                lvl = str(rec.get("level") or "info")
                lvl_color = _LEVEL_COLORS.get(lvl, "info")
                details_list = rec.get("details") if isinstance(rec.get("details"), list) else []
                detail_preview = " ；".join(str(x) for x in details_list[:3])
                if len(details_list) > 3:
                    detail_preview += f" …（共 {len(details_list)} 条）"
                sup_n = int(rec.get("suppressed_count") or 0)
                if sup_n > 0:
                    detail_preview = f"[已降噪 {sup_n}] {detail_preview}"

                rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "props": {"class": "text-no-wrap text-caption"}, "text": hhmmss},
                            {"component": "td", "content": [{"component": "VChip", "props": {"size": "x-small", "color": cat_color, "variant": "tonal"}, "text": cat_label}]},
                            {"component": "td", "props": {"class": "text-no-wrap text-caption"}, "content": [{"component": "VChip", "props": {"size": "x-small", "color": lvl_color, "variant": "outlined"}, "text": str(rec.get("action_summary") or "-")}]},
                            {"component": "td", "props": {"class": "text-no-wrap text-body-2"}, "text": str(rec.get("count") or 0)},
                            {"component": "td", "props": {"class": "text-caption"}, "text": detail_preview or str(rec.get("title") or "")},
                        ],
                    }
                )

            day_panels.append(
                {
                    "component": "VExpansionPanel",
                    "content": [
                        {
                            "component": "VExpansionPanelTitle",
                            "content": [{"component": "div", "props": {"class": "d-flex align-center flex-wrap ga-2"}, "content": title_chips}],
                        },
                        {
                            "component": "VExpansionPanelText",
                            "content": [
                                {
                                    "component": "VTable",
                                    "props": {"density": "compact", "hover": True},
                                    "content": [
                                        {"component": "thead", "content": [{"component": "tr", "content": [{"component": "th", "text": t} for t in ("时间", "类别", "摘要", "数量", "明细")]}]},
                                        {"component": "tbody", "content": rows},
                                    ],
                                }
                            ],
                        },
                    ],
                }
            )

        sections.append(
            {
                "component": "VExpansionPanels",
                "props": {"multiple": True, "variant": "accordion"},
                "content": day_panels,
            }
        )
        return sections
