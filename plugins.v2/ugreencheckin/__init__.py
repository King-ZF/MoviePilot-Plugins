"""UGreenCheckin — MoviePilot v2/v3 plugin for real UGNAS Community check-in."""
from __future__ import annotations

import random
import threading
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Tuple

from apscheduler.triggers.cron import CronTrigger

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

from .client import (
    DEFAULT_BASE_URL,
    CheckinResult,
    UGreenCheckinClient,
    has_auth_cookie,
    resolve_cookie,
)

NOTIFY_DIVIDER = "━━━━━━━━━━━━━━"
MAX_HISTORY_ITEMS = 90
DEFAULT_CRON_START_MIN = 13  # 00:13
DEFAULT_CRON_END_MIN = 5 * 60 + 45  # 05:45


def generate_random_default_cron() -> str:
    """Generate a random daily cron strictly within 00:13 ~ 05:45."""
    total_min = random.randint(DEFAULT_CRON_START_MIN, DEFAULT_CRON_END_MIN)
    hour, minute = divmod(total_min, 60)
    return f"{minute} {hour} * * *"

_STATUS_UI_META: Dict[str, Tuple[str, str]] = {
    "SIGNED_OK": ("签到成功", "success"),
    "ALREADY_SIGNED": ("今日已签", "info"),
    "CHECK_OK": ("待签到", "warning"),
    "LOGIN_EXPIRED": ("登录失效", "error"),
    "NO_COOKIE": ("缺少凭证", "warning"),
    "ERROR": ("执行异常", "error"),
}


def _safe_int(value: Any, default: int, min_val: int, max_val: int) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return max(min_val, min(max_val, parsed))


class UGreenCheckin(_PluginBase):
    """绿联私有云社区（club.ugnas.com）每日自动签到插件。"""

    plugin_name = "绿联社区签到"
    plugin_desc = (
        "绿联私有云社区（club.ugnas.com）每日自动签到：支持 CookieCloud 自动同步、"
        "提取 formhash 直调官方签到接口、签到后页面复查核验、可视化签到月历与定向通知。"
    )
    plugin_icon = "https://raw.githubusercontent.com/ZACKLZ/MoviePilot-Plugins/main/icons/UGreenCheckin.png"
    plugin_version = "1.0.1"
    plugin_author = "ZACKLZ"
    author_url = "https://github.com/ZACKLZ"
    plugin_config_prefix = "ugreencheckin_"
    plugin_order = 26
    auth_level = 1

    # Runtime configuration
    _enabled: bool = False
    _notify: bool = True
    _notify_mode: str = "always"
    _notify_channel: str = ""
    _notify_mtype: str = "Plugin"
    _cron: str = ""
    _random_delay_max: int = 180
    _cookie_source: str = "cookiecloud_first"
    _cookie: str = ""
    _proxy: str = ""
    _retry_count: int = 2
    _retry_interval: int = 30
    _history_days: int = 30

    # Internal / testability hooks
    _base_url: str = DEFAULT_BASE_URL
    _trust_env: bool = True
    _cookiecloud_loader: Optional[Callable[[], Tuple[str, str]]] = None
    _run_lock: Optional[threading.Lock] = None
    _stop_event: Optional[threading.Event] = None

    def _get_or_create_default_cron(self) -> str:
        saved = self.get_data("default_cron")
        if isinstance(saved, str) and saved.strip():
            return saved.strip()
        cron = generate_random_default_cron()
        self.save_data("default_cron", cron)
        return cron

    def init_plugin(self, config: Optional[dict] = None) -> None:
        config = dict(config or {})
        if self._stop_event is not None:
            self._stop_event.set()
        self._stop_event = threading.Event()
        if self._run_lock is None:
            self._run_lock = threading.Lock()

        self._enabled = bool(config.get("enabled", False))
        self._notify = bool(config.get("notify", True))
        self._notify_mode = (config.get("notify_mode") or "always").strip() or "always"
        self._notify_channel = (config.get("notify_channel") or "").strip()
        self._notify_mtype = (config.get("notify_mtype") or "Plugin").strip() or "Plugin"
        raw_cron = (config.get("cron") or "").strip()
        self._cron = raw_cron or self._get_or_create_default_cron()
        self._random_delay_max = _safe_int(config.get("random_delay_max"), 180, 0, 1800)
        self._cookie_source = (config.get("cookie_source") or "cookiecloud_first").strip() or "cookiecloud_first"
        self._cookie = (config.get("cookie") or "").strip()
        self._proxy = (config.get("proxy") or "").strip()
        self._retry_count = _safe_int(config.get("retry_count"), 2, 0, 5)
        self._retry_interval = _safe_int(config.get("retry_interval"), 30, 0, 300)
        self._history_days = _safe_int(config.get("history_days"), 30, 1, 180)

        run_now = bool(config.get("run_now", False))
        check_only_now = bool(config.get("check_only_now", False))
        clear_history = bool(config.get("clear_history", False))

        if run_now or check_only_now or clear_history:
            config["run_now"] = False
            config["check_only_now"] = False
            config["clear_history"] = False
            self.update_config(config)

        if clear_history:
            self.save_data("history", [])
            self.save_data("last_state", {})
            logger.info("[UGreenCheckin] 已清空历史签到记录与状态缓存")

        if run_now:
            threading.Thread(
                target=self.run_checkin,
                kwargs={"check_only": False, "is_manual": True},
                daemon=True,
            ).start()
        elif check_only_now:
            threading.Thread(
                target=self.run_checkin,
                kwargs={"check_only": True, "is_manual": True},
                daemon=True,
            ).start()

    def get_state(self) -> bool:
        return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def get_api(self) -> List[Dict[str, Any]]:
        return []

    def get_service(self) -> List[Dict[str, Any]]:
        if not self._enabled or not self._cron:
            return []
        try:
            trigger = CronTrigger.from_crontab(self._cron)
        except Exception as exc:
            fallback = self._get_or_create_default_cron()
            logger.warning(f"[UGreenCheckin] Cron 表达式无效 '{self._cron}'({exc})，回退默认 {fallback}")
            trigger = CronTrigger.from_crontab(fallback)
        return [
            {
                "id": "UGreenCheckin_daily",
                "name": "绿联社区 · 每日签到",
                "trigger": trigger,
                "func": self.run_scheduled_checkin,
                "kwargs": {},
            }
        ]

    def stop_service(self) -> None:
        if self._stop_event is not None:
            self._stop_event.set()

    # ------------------------------------------------------------------
    # Notification helpers (MP v3 dual-track plain text + rich blocks)
    # ------------------------------------------------------------------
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
        logger.warning(f"[UGreenCheckin] 未知通知渠道配置 '{name}'，将回退到 MP 全局路由")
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
            logger.warning(f"[UGreenCheckin] 发送通知失败: {exc}")

    def _should_notify(self, status: str, is_manual: bool) -> bool:
        if not self._notify:
            return False
        if is_manual:
            return True
        mode = (self._notify_mode or "always").strip().lower()
        if mode == "error_only":
            return status in ("LOGIN_EXPIRED", "NO_COOKIE", "ERROR")
        if mode == "on_sign_or_error":
            return status in ("SIGNED_OK", "LOGIN_EXPIRED", "NO_COOKIE", "ERROR")
        return True

    @staticmethod
    def _format_notify(result: CheckinResult, check_only: bool = False) -> Tuple[str, str, List[Tuple[Optional[str], Optional[str]]]]:
        st = result.status
        prefix = "【绿联社区检测】" if check_only else "【绿联社区签到】"

        title_map = {
            "SIGNED_OK": f"{prefix}签到成功",
            "ALREADY_SIGNED": f"{prefix}今日已签到",
            "CHECK_OK": f"{prefix}待签到（登录有效）",
            "LOGIN_EXPIRED": f"{prefix}登录态失效",
            "NO_COOKIE": f"{prefix}未配置凭证",
            "ERROR": f"{prefix}执行失败",
        }
        title = title_map.get(st, prefix)

        info_lines: List[str] = []
        blocks: List[Tuple[Optional[str], Optional[str]]] = []

        if result.username:
            acct = f"{result.username}（{result.user_group}）" if result.user_group else result.username
            info_lines.append(f"账号：{acct}")
            blocks.append(("账号", acct))

        if result.streak is not None:
            info_lines.append(f"连续签到：{result.streak} 天")
            blocks.append(("连续签到", f"{result.streak} 天"))

        if result.credits_after is not None:
            if result.credits_delta is not None and result.credits_delta > 0:
                credit_txt = f"{result.credits_after}（+{result.credits_delta}）"
            elif result.reward_points:
                credit_txt = f"{result.credits_after}（本次 +{result.reward_points}）"
            else:
                credit_txt = str(result.credits_after)
            info_lines.append(f"当前积分：{credit_txt}")
            blocks.append(("当前积分", credit_txt))
        elif result.reward_points:
            info_lines.append(f"本次奖励：+{result.reward_points} 积分")
            blocks.append(("本次奖励", f"+{result.reward_points} 积分"))

        if result.month and result.month_signed_days > 0:
            month_txt = f"{result.month} 已签 {result.month_signed_days} 天（+{result.month_total_points} 分）"
            info_lines.append(f"本月统计：{month_txt}")
            blocks.append(("本月统计", month_txt))

        if result.cookie_source:
            info_lines.append(f"凭证来源：{result.cookie_source}")
            blocks.append(("凭证来源", result.cookie_source))

        info_lines.append(f"结果说明：{result.message}")
        blocks.append(("结果说明", result.message))

        if st == "LOGIN_EXPIRED":
            action_tip = "请在浏览器重新登录 club.ugnas.com（启用 CookieCloud 会自动同步，或在插件页更新手动 Cookie）"
            info_lines.append(f"处理建议：{action_tip}")
            blocks.append(("处理建议", action_tip))
        elif st == "NO_COOKIE":
            action_tip = "请检查 MP CookieCloud 服务是否包含 club.ugnas.com，或在插件配置页填入手动 Cookie"
            info_lines.append(f"处理建议：{action_tip}")
            blocks.append(("处理建议", action_tip))

        plain_lines = [NOTIFY_DIVIDER, *(f"• {line}" for line in info_lines)]
        if result.checked_at:
            plain_lines.extend([NOTIFY_DIVIDER, f"时间：{result.checked_at}"])
        return title, "\n".join(plain_lines), blocks

    # ------------------------------------------------------------------
    # Execution & Persistence
    # ------------------------------------------------------------------
    def run_scheduled_checkin(self) -> dict:
        if not self._enabled:
            return {"status": "DISABLED", "message": "插件未启用"}
        if self._stop_event is None:
            self._stop_event = threading.Event()
        delay_max = max(0, int(self._random_delay_max))
        if delay_max > 0:
            delay = random.uniform(0, delay_max)
            logger.info(f"[UGreenCheckin] 定时任务将在 {delay:.1f} 秒随机抖动后执行")
            if self._stop_event.wait(delay):
                logger.info("[UGreenCheckin] 插件停止，取消本轮定时签到")
                return {"status": "CANCELLED", "message": "插件已停止"}
        return self.run_checkin(check_only=False, is_manual=False)

    def _persist_run(self, result: CheckinResult, check_only: bool) -> dict:
        prev_state = self.get_data("last_state") or {}
        state_dict = result.to_dict()
        state_dict["check_only"] = check_only

        # Preserve last known calendar & account overview on transient errors / logout
        if not state_dict.get("calendar_days") and isinstance(prev_state, dict) and prev_state.get("calendar_days"):
            for key in (
                "month",
                "month_signed_days",
                "month_total_points",
                "calendar_days",
            ):
                state_dict[key] = prev_state.get(key)
        if not state_dict.get("username") and isinstance(prev_state, dict) and prev_state.get("username"):
            for key in ("uid", "username", "user_group", "streak", "credits_after"):
                if state_dict.get(key) in (None, ""):
                    state_dict[key] = prev_state.get(key)

        self.save_data("last_state", state_dict)

        if not check_only:
            history = self.get_data("history") or []
            if not isinstance(history, list):
                history = []
            entry = {
                "checked_at": result.checked_at,
                "status": result.status,
                "message": result.message,
                "username": result.username,
                "streak": result.streak,
                "credits_after": result.credits_after,
                "credits_delta": result.credits_delta,
                "reward_points": result.reward_points,
                "cookie_source": result.cookie_source,
                "attempts": result.attempts,
            }
            history.insert(0, entry)
            cutoff = (datetime.now() - timedelta(days=max(1, int(self._history_days)))).strftime("%Y-%m-%d %H:%M:%S")
            pruned = [
                item
                for item in history
                if isinstance(item, dict) and str(item.get("checked_at") or "") >= cutoff
            ][:MAX_HISTORY_ITEMS]
            self.save_data("history", pruned)

        return state_dict

    def run_checkin(self, check_only: bool = False, is_manual: bool = False) -> dict:
        if self._run_lock is None:
            self._run_lock = threading.Lock()
        if self._stop_event is None:
            self._stop_event = threading.Event()

        if not self._run_lock.acquire(blocking=False):
            logger.info("[UGreenCheckin] 已有签到任务正在执行，跳过重复触发")
            return {"status": "BUSY", "message": "签到任务正在执行中"}

        try:
            cookie, source_label, resolve_detail = resolve_cookie(
                cookie_source=self._cookie_source,
                manual_cookie=self._cookie,
                cc_loader=self._cookiecloud_loader,
            )
            logger.info(
                f"[UGreenCheckin] 开始{'检测' if check_only else '签到'} | "
                f"凭证来源={source_label} | len={len(cookie)} | has_auth={has_auth_cookie(cookie)}"
            )

            if not cookie:
                result = CheckinResult(
                    status="NO_COOKIE",
                    message=resolve_detail or "未获取到有效 Cookie",
                    cookie_source=source_label,
                    checked_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                )
            else:
                client = UGreenCheckinClient(
                    cookie=cookie,
                    base_url=self._base_url,
                    proxy=self._proxy,
                    cookie_source=source_label,
                    trust_env=self._trust_env,
                )
                if check_only:
                    result = client.inspect()
                else:
                    result = client.checkin(
                        retry_count=self._retry_count,
                        retry_interval=self._retry_interval,
                        stop_event=self._stop_event,
                    )

            logger.info(
                f"[UGreenCheckin] 执行结束 | status={result.status} | "
                f"streak={result.streak} | credits={result.credits_after} | msg={result.message}"
            )
            state_dict = self._persist_run(result, check_only=check_only)

            if self._should_notify(result.status, is_manual=is_manual):
                title, text, blocks = self._format_notify(result, check_only=check_only)
                self._send_notify(title, text, blocks=blocks)

            return state_dict
        except Exception as exc:
            logger.error(f"[UGreenCheckin] 签到流程未捕获异常: {exc}")
            err_res = CheckinResult(
                status="ERROR",
                message=str(exc),
                cookie_source=self._cookie_source,
                checked_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            )
            state_dict = self._persist_run(err_res, check_only=check_only)
            if self._should_notify(err_res.status, is_manual=is_manual):
                title, text, blocks = self._format_notify(err_res, check_only=check_only)
                self._send_notify(title, text, blocks=blocks)
            return state_dict
        finally:
            self._run_lock.release()

    # ------------------------------------------------------------------
    # MoviePilot Plugin Configuration Form & Dashboard Page
    # ------------------------------------------------------------------
    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        default_cron = self._cron or self._get_or_create_default_cron()
        cookie_source_items = [
            {"title": "CookieCloud 优先（推荐，过期兜底手动）", "value": "cookiecloud_first"},
            {"title": "手动 Cookie 优先（兜底 CookieCloud）", "value": "manual_first"},
            {"title": "仅使用 CookieCloud", "value": "cookiecloud_only"},
            {"title": "仅使用手动 Cookie", "value": "manual_only"},
        ]
        notify_mode_items = [
            {"title": "每次执行都发送通知", "value": "always"},
            {"title": "仅新签到成功或异常告警（静默重复已签）", "value": "on_sign_or_error"},
            {"title": "仅登录失效/异常时告警", "value": "error_only"},
        ]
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

        return [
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
                                "content": [{"component": "VSwitch", "props": {"model": "notify", "label": "发送消息通知"}}],
                            },
                        ],
                    },
                    {
                        "component": "VTabs",
                        "props": {"model": "_tabs", "color": "primary", "grow": True},
                        "content": [
                            {"component": "VTab", "props": {"value": "basic", "class": "text-none"}, "text": "签到与凭证"},
                            {"component": "VTab", "props": {"value": "advanced", "class": "text-none"}, "text": "通知与高级"},
                        ],
                    },
                    {"component": "VDivider", "props": {"class": "mb-2"}},
                    {
                        "component": "VWindow",
                        "props": {"model": "_tabs", "style": "overflow: visible;"},
                        "content": [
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
                                                            "text": "直接提取签到页 formhash 调用官方签到接口（action=sign）并复查连签/积分与官方月历，确保连续签到记录与官方月历准确点亮；首次安装自动在 00:13~05:45 之间生成随机默认时间。",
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
                                                "props": {"cols": 12, "md": 4},
                                                "content": [
                                                    {
                                                        "component": "VCronField",
                                                        "props": {
                                                            "model": "cron",
                                                            "label": "签到周期",
                                                            "placeholder": default_cron,
                                                            "hint": "首次安装自动在 00:13~05:45 随机生成（也可按需自定义）",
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
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "random_delay_max",
                                                            "label": "定时随机延迟上限（秒）",
                                                            "type": "number",
                                                            "placeholder": "180",
                                                            "hint": "仅对定时生效，0 为准点执行，手动立即执行不等待",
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
                                                        "component": "VSelect",
                                                        "props": {
                                                            "model": "cookie_source",
                                                            "label": "Cookie 获取策略",
                                                            "items": cookie_source_items,
                                                            "hint": "建议保留 CookieCloud 优先，日常登录自动同步",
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
                                                "props": {"cols": 12},
                                                "content": [
                                                    {
                                                        "component": "VTextarea",
                                                        "props": {
                                                            "model": "cookie",
                                                            "label": "手动 Cookie（可选，作兜底或手动模式）",
                                                            "rows": 3,
                                                            "placeholder": "6LQh_2132_saltkey=...; 6LQh_2132_auth=...",
                                                            "hint": "若已开启 MoviePilot CookieCloud 且包含 club.ugnas.com，此处留空即可",
                                                            "persistent-hint": True,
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
                                                "props": {"cols": 12, "md": 4},
                                                "content": [
                                                    {
                                                        "component": "VSwitch",
                                                        "props": {
                                                            "model": "run_now",
                                                            "label": "立即执行一次签到",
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
                                                            "model": "check_only_now",
                                                            "label": "仅检测登录与状态（只读）",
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
                                                            "model": "clear_history",
                                                            "label": "清空历史签到记录",
                                                        },
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                ],
                            },
                            {
                                "component": "VWindowItem",
                                "props": {"value": "advanced", "class": "pt-4 px-1"},
                                "content": [
                                    {
                                        "component": "VRow",
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 4},
                                                "content": [
                                                    {
                                                        "component": "VSelect",
                                                        "props": {
                                                            "model": "notify_mode",
                                                            "label": "定时通知策略",
                                                            "items": notify_mode_items,
                                                            "hint": "手动点击「立即执行」只要开着通知开关均会推送",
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
                                                        "component": "VSelect",
                                                        "props": {
                                                            "model": "notify_channel",
                                                            "label": "指定推送渠道（可选）",
                                                            "items": notify_channel_items,
                                                            "hint": "留空跟随 MP 全局设置；指定后仅向该渠道发送",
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
                                                        "component": "VSelect",
                                                        "props": {
                                                            "model": "notify_mtype",
                                                            "label": "通知消息类型",
                                                            "items": notify_mtype_items,
                                                            "hint": "需在目标渠道的 MP 通知开关中勾选对应类型",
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
                                                "props": {"cols": 12, "md": 6},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "proxy",
                                                            "label": "HTTP/SOCKS 代理（可选）",
                                                            "placeholder": "http://192.168.1.100:7890",
                                                            "hint": "直连国内站点通常留空即可",
                                                            "persistent-hint": True,
                                                        },
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 2},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "retry_count",
                                                            "label": "失败重试次数",
                                                            "type": "number",
                                                            "placeholder": "2",
                                                        },
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 2},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "retry_interval",
                                                            "label": "重试间隔（秒）",
                                                            "type": "number",
                                                            "placeholder": "30",
                                                        },
                                                    }
                                                ],
                                            },
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 2},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "history_days",
                                                            "label": "历史保留天数",
                                                            "type": "number",
                                                            "placeholder": "30",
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
        ], {
            "_tabs": "basic",
            "enabled": False,
            "notify": True,
            "notify_mode": "always",
            "notify_channel": "",
            "notify_mtype": "Plugin",
            "cron": default_cron,
            "random_delay_max": 180,
            "cookie_source": "cookiecloud_first",
            "cookie": "",
            "proxy": "",
            "retry_count": 2,
            "retry_interval": 30,
            "history_days": 30,
            "run_now": False,
            "check_only_now": False,
            "clear_history": False,
        }

    @staticmethod
    def _status_chip(status: str, size: str = "small") -> dict:
        label, color = _STATUS_UI_META.get(status, (status or "未知", "default"))
        return {
            "component": "VChip",
            "props": {"color": color, "size": size, "variant": "tonal", "class": "text-no-wrap"},
            "text": label,
        }

    @staticmethod
    def _stat_box(label: str, value: str, color: str = "primary") -> dict:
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
        state = self.get_data("last_state") or {}
        history = self.get_data("history") or []
        if not isinstance(state, dict):
            state = {}
        if not isinstance(history, list):
            history = []

        if not state and not history:
            return [
                {
                    "component": "VAlert",
                    "props": {
                        "type": "info",
                        "variant": "tonal",
                        "class": "ma-2",
                        "text": "暂无绿联社区签到记录。请在插件配置页确认 CookieCloud / 手动 Cookie 后，开启「立即执行一次签到」或「仅检测登录与状态」完成初始化。",
                    },
                }
            ]

        sections: List[dict] = []

        status = str(state.get("status") or "")
        username = str(state.get("username") or "未识别用户")
        user_group = str(state.get("user_group") or "")
        streak = state.get("streak")
        credits_after = state.get("credits_after")
        credits_delta = state.get("credits_delta")
        month = str(state.get("month") or "")
        month_signed = int(state.get("month_signed_days") or 0)
        month_pts = int(state.get("month_total_points") or 0)
        cookie_source = str(state.get("cookie_source") or "-")
        checked_at = str(state.get("checked_at") or "-")
        message = str(state.get("message") or "")

        streak_text = f"{streak} 天" if streak is not None else "-"
        if credits_after is not None:
            credits_text = (
                f"{credits_after} (+{credits_delta})"
                if isinstance(credits_delta, int) and credits_delta > 0
                else str(credits_after)
            )
        else:
            credits_text = "-"

        header_chips: List[dict] = [
            self._status_chip(status),
            {
                "component": "VChip",
                "props": {"size": "small", "variant": "outlined", "class": "text-no-wrap"},
                "text": f"账号：{username}",
            },
        ]
        if user_group:
            header_chips.append(
                {
                    "component": "VChip",
                    "props": {"size": "small", "color": "secondary", "variant": "tonal", "class": "text-no-wrap"},
                    "text": user_group,
                }
            )
        header_chips.append(
            {
                "component": "VChip",
                "props": {"size": "small", "variant": "tonal", "class": "text-no-wrap"},
                "text": f"凭证：{cookie_source}",
            }
        )

        overview_card = {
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
                                self._stat_box("连续签到", streak_text, "success"),
                                self._stat_box("社区总积分", credits_text, "primary"),
                                self._stat_box(f"本月已签{f' ({month})' if month else ''}", f"{month_signed} 天", "info"),
                                self._stat_box("本月签到收益", f"+{month_pts} 分", "warning"),
                            ],
                        },
                        {
                            "component": "div",
                            "props": {"class": "text-caption text-medium-emphasis mt-3"},
                            "text": f"最近执行：{checked_at} ｜ {message}",
                        },
                    ],
                },
            ],
        }
        sections.append(overview_card)

        cal_days = state.get("calendar_days") or []
        if isinstance(cal_days, list) and cal_days:
            total_days = len(cal_days)
            unsigned_days = max(0, total_days - month_signed)
            day_chips: List[dict] = []
            for d in cal_days:
                if not isinstance(d, dict):
                    continue
                day_num = d.get("day")
                is_signed = bool(d.get("signed"))
                is_today = bool(d.get("is_today"))
                pts = int(d.get("reward_points") or 0)
                reward_tip = str(d.get("reward_text") or "").strip()

                if is_signed:
                    label = f"{day_num}日 ✓+{pts}" if pts > 1 else f"{day_num}日 ✓"
                    chip_props = {
                        "size": "small",
                        "color": "success",
                        "variant": "elevated" if is_today else "tonal",
                        "title": reward_tip or "已签到",
                    }
                elif is_today:
                    label = f"{day_num}日 · 今日"
                    chip_props = {
                        "size": "small",
                        "color": "warning",
                        "variant": "outlined",
                        "title": "今日待签到",
                    }
                else:
                    label = f"{day_num}日"
                    chip_props = {
                        "size": "small",
                        "color": "default",
                        "variant": "outlined",
                        "title": "未签到",
                    }
                day_chips.append({"component": "VChip", "props": chip_props, "text": label})

            calendar_card = {
                "component": "VCard",
                "props": {"variant": "outlined", "class": "mb-3"},
                "content": [
                    {
                        "component": "VCardTitle",
                        "props": {"class": "d-flex align-center flex-wrap ga-2 py-3"},
                        "content": [
                            {
                                "component": "span",
                                "props": {"class": "text-subtitle-1 font-weight-bold"},
                                "text": f"官方签到月历 · {month or '本月'}",
                            },
                            {
                                "component": "VChip",
                                "props": {"size": "x-small", "color": "success", "variant": "tonal"},
                                "text": f"已签 {month_signed} 天",
                            },
                            {
                                "component": "VChip",
                                "props": {"size": "x-small", "color": "default", "variant": "tonal"},
                                "text": f"未签 {unsigned_days} 天",
                            },
                            {
                                "component": "VChip",
                                "props": {"size": "x-small", "color": "warning", "variant": "tonal"},
                                "text": f"+{month_pts} 分",
                            },
                        ],
                    },
                    {
                        "component": "VCardText",
                        "content": [
                            {
                                "component": "div",
                                "props": {"class": "d-flex flex-wrap ga-2"},
                                "content": day_chips,
                            }
                        ],
                    },
                ],
            }
            sections.append(calendar_card)

        hist_rows: List[dict] = []
        for rec in history[:30]:
            if not isinstance(rec, dict):
                continue
            r_status = str(rec.get("status") or "")
            r_streak = rec.get("streak")
            r_credits = rec.get("credits_after")
            r_delta = rec.get("credits_delta")
            r_pts = rec.get("reward_points")
            if r_credits is not None:
                if isinstance(r_delta, int) and r_delta > 0:
                    c_str = f"{r_credits} (+{r_delta})"
                elif r_pts:
                    c_str = f"{r_credits} (+{r_pts})"
                else:
                    c_str = str(r_credits)
            else:
                c_str = f"+{r_pts}" if r_pts else "-"
            hist_rows.append(
                {
                    "component": "tr",
                    "content": [
                        {
                            "component": "td",
                            "props": {"class": "text-no-wrap text-caption"},
                            "text": str(rec.get("checked_at") or "-"),
                        },
                        {"component": "td", "content": [self._status_chip(r_status, size="x-small")]},
                        {
                            "component": "td",
                            "props": {"class": "text-no-wrap text-body-2"},
                            "text": f"{r_streak} 天" if r_streak is not None else "-",
                        },
                        {
                            "component": "td",
                            "props": {"class": "text-no-wrap text-body-2"},
                            "text": c_str,
                        },
                        {
                            "component": "td",
                            "props": {"class": "text-no-wrap text-caption"},
                            "text": str(rec.get("cookie_source") or "-"),
                        },
                        {
                            "component": "td",
                            "props": {"class": "text-body-2"},
                            "text": str(rec.get("message") or ""),
                        },
                    ],
                }
            )

        history_panel_body = (
            [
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
                                        {"component": "th", "text": t}
                                        for t in ("时间", "状态", "连签", "积分", "凭证来源", "详情")
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": hist_rows},
                    ],
                }
            ]
            if hist_rows
            else [{"component": "div", "props": {"class": "text-body-2 text-medium-emphasis"}, "text": "暂无历史签到记录"}]
        )

        sections.append(
            {
                "component": "VExpansionPanels",
                "props": {"multiple": True, "variant": "accordion"},
                "content": [
                    {
                        "component": "VExpansionPanel",
                        "content": [
                            {
                                "component": "VExpansionPanelTitle",
                                "content": [
                                    {
                                        "component": "div",
                                        "props": {"class": "d-flex align-center ga-2"},
                                        "content": [
                                            {
                                                "component": "span",
                                                "props": {"class": "text-subtitle-2 font-weight-bold"},
                                                "text": "历史签到记录",
                                            },
                                            {
                                                "component": "VChip",
                                                "props": {"size": "x-small", "variant": "tonal"},
                                                "text": f"{len(history)} 条",
                                            },
                                        ],
                                    }
                                ],
                            },
                            {"component": "VExpansionPanelText", "content": history_panel_body},
                        ],
                    }
                ],
            }
        )

        return sections
