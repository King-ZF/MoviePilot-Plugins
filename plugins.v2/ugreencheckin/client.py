"""Pure-Python HTTP client, DOM parser, and CookieCloud resolver for UGNAS Community."""
from __future__ import annotations

import html as html_lib
import json
import re
import threading
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime
from typing import Callable, Dict, List, Optional, Tuple

DEFAULT_BASE_URL = "https://club.ugnas.com"
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

_LOGOUT_URL_HINTS = ("/account/login", "member.php?mod=logging")
_LOGOUT_TEXT_HINTS = (
    "您尚未登录",
    "登录状态已失效",
    "登录 UGREEN 账号",
    "请先登录",
    "需要先登录才能继续本操作",
)

_UID_RE = re.compile(r"discuz_uid\s*=\s*['\"](\d+)['\"]")
_USERNAME_RE = re.compile(
    r'<a\b[^>]*class=["\'][^"\']*\bkmname\b[^"\']*["\'][^>]*>(.*?)</a>',
    re.I | re.S,
)
_USERGROUP_RE = re.compile(
    r'<a\b[^>]*ac=usergroup[^>]*>(?:<font[^>]*>)?(.*?)(?:</font>)?</a>',
    re.I | re.S,
)
_CREDITS_RE = re.compile(r"积分\s*[:：]\s*(\d+)")
_STREAK_STRONG_RE = re.compile(r'<strong\b[^>]*id=["\']checkin-streak["\'][^>]*>\s*(\d+)\s*</strong>', re.I)
_STREAK_TEXT_RE = re.compile(r"已连续签到\s*(?:<[^>]+>\s*)*(\d+)\s*(?:</[^>]+>\s*)*天")
_DONE_BUTTON_RE = re.compile(
    r'<button\b[^>]*class=["\'][^"\']*\bugreen-checkin-button\b[^"\']*\bis-done\b[^"\']*["\'][^>]*>',
    re.I,
)
_SUBMIT_BUTTON_RE = re.compile(
    r'<button\b[^>]*id=["\']ugreen-checkin-submit["\'][^>]*>',
    re.I,
)
_FORMHASH_JS_RE = re.compile(
    r"formhash\s*=\s*['\"]\s*\+\s*encodeURIComponent\(\s*['\"]([0-9a-fA-F]{6,16})['\"]\s*\)"
)
_FORMHASH_QUERY_RE = re.compile(r"formhash=([0-9a-fA-F]{6,16})")
_FORMHASH_INPUT_RE = re.compile(
    r'name=["\']formhash["\'][^>]*value=["\']([0-9a-fA-F]{6,16})["\']',
    re.I,
)
_MONTH_NAV_RE = re.compile(
    r'<div\b[^>]*class=["\'][^"\']*\bugreen-checkin-month-nav\b[^"\']*["\'][^>]*>.*?<strong>\s*(\d{4}-\d{2})\s*</strong>',
    re.I | re.S,
)
_CALENDAR_DIV_RE = re.compile(
    r'<div\b[^>]*class=["\'][^"\']*\bugreen-checkin-calendar\b[^"\']*["\'][^>]*>(.*?)</div>',
    re.I | re.S,
)
_SPAN_RE = re.compile(r"<span\b([^>]*)>(.*?)</span>", re.I | re.S)
_ATTR_CLASS_RE = re.compile(r'class=["\']([^"\']*)["\']', re.I)
_ATTR_TITLE_RE = re.compile(r'title=["\']([^"\']*)["\']', re.I)
_EM_DAY_RE = re.compile(r"<em>\s*(\d{1,2})\s*</em>", re.I)
_REWARD_POINTS_RE = re.compile(r"(\d+)\s*积分")
_TAG_STRIP_RE = re.compile(r"<[^>]+>")


@dataclass
class CalendarDay:
    """Single day entry parsed from the official UGNAS monthly check-in calendar."""

    day: int
    signed: bool
    is_today: bool = False
    reward_text: str = ""
    reward_points: int = 0

    def to_dict(self) -> dict:
        return {
            "day": self.day,
            "signed": self.signed,
            "is_today": self.is_today,
            "reward_text": self.reward_text,
            "reward_points": self.reward_points,
        }


@dataclass
class CheckinPageState:
    """Parsed state of https://club.ugnas.com/plugin.php?id=ugreen_checkin."""

    logged_in: bool
    uid: str = ""
    username: str = ""
    user_group: str = ""
    credits: Optional[int] = None
    streak: Optional[int] = None
    signed_today: bool = False
    formhash: str = ""
    month: str = ""
    calendar_days: List[CalendarDay] = field(default_factory=list)
    final_url: str = ""
    logout_reason: str = ""

    @property
    def month_signed_days(self) -> int:
        return sum(1 for item in self.calendar_days if item.signed)

    @property
    def month_total_points(self) -> int:
        return sum(int(item.reward_points or 0) for item in self.calendar_days if item.signed)

    @property
    def today_reward_points(self) -> Optional[int]:
        for item in self.calendar_days:
            if item.is_today and item.signed and item.reward_points > 0:
                return item.reward_points
        return None


@dataclass
class CheckinResult:
    """Structured outcome of an inspect or real check-in execution."""

    status: str  # SIGNED_OK | ALREADY_SIGNED | LOGIN_EXPIRED | NO_COOKIE | ERROR | CHECK_OK
    message: str
    cookie_source: str = ""
    uid: str = ""
    username: str = ""
    user_group: str = ""
    streak: Optional[int] = None
    credits_before: Optional[int] = None
    credits_after: Optional[int] = None
    credits_delta: Optional[int] = None
    reward_points: Optional[int] = None
    month: str = ""
    month_signed_days: int = 0
    month_total_points: int = 0
    calendar_days: List[dict] = field(default_factory=list)
    checked_at: str = ""
    attempts: int = 1

    def to_dict(self) -> dict:
        return {
            "status": self.status,
            "message": self.message,
            "cookie_source": self.cookie_source,
            "uid": self.uid,
            "username": self.username,
            "user_group": self.user_group,
            "streak": self.streak,
            "credits_before": self.credits_before,
            "credits_after": self.credits_after,
            "credits_delta": self.credits_delta,
            "reward_points": self.reward_points,
            "month": self.month,
            "month_signed_days": self.month_signed_days,
            "month_total_points": self.month_total_points,
            "calendar_days": list(self.calendar_days),
            "checked_at": self.checked_at,
            "attempts": self.attempts,
        }


def _strip_html(raw: str) -> str:
    return html_lib.unescape(_TAG_STRIP_RE.sub("", raw or "")).strip()


def has_auth_cookie(cookie_str: str) -> bool:
    """Check whether a cookie string contains a Discuz auth cookie (without logging secrets)."""
    pairs = parse_cookie_pairs(cookie_str)
    return any(k.endswith("_auth") and bool(v) for k, v in pairs.items())


def parse_cookie_pairs(cookie_str: str) -> Dict[str, str]:
    """Parse a raw Cookie header string into an insertion-ordered {name: value} mapping."""
    cleaned = (cookie_str or "").replace("\r", " ").replace("\n", "; ").strip()
    if cleaned.lower().startswith("cookie:"):
        cleaned = cleaned.split(":", 1)[1].strip()
    pairs: Dict[str, str] = {}
    for part in cleaned.split(";"):
        segment = part.strip()
        if not segment or "=" not in segment:
            continue
        name, value = segment.split("=", 1)
        name = name.strip()
        value = value.strip()
        if name:
            pairs[name] = value
    return pairs


def merge_cookie_strings(*cookie_strs: str, ensure_bbrules: bool = True) -> str:
    """Merge cookie strings left-to-right (later overrides earlier) and ensure BBRules cookie."""
    merged: Dict[str, str] = {}
    for raw in cookie_strs:
        for name, value in parse_cookie_pairs(raw).items():
            merged[name] = value
    if not merged:
        return ""
    if ensure_bbrules and "6LQh_2132_BBRules_ok" not in merged:
        merged["6LQh_2132_BBRules_ok"] = "1"
    return "; ".join(f"{k}={v}" for k, v in merged.items())


def _normalize_cookie_domain(raw_key: str) -> Tuple[str, str]:
    key = (raw_key or "").strip().lower()
    if "://" in key:
        key = urllib.parse.urlparse(key).netloc.lower()
    key = key.split(":", 1)[0].split("/", 1)[0].strip()
    return key, key.lstrip(".")


def extract_ugnas_cookie_from_map(
    cookie_map: Dict[str, str],
    target_host: str = "club.ugnas.com",
) -> str:
    """Select and merge matching domain cookies from broadest parent domain to target host."""
    if not cookie_map:
        return ""
    host = target_host.split(":", 1)[0].strip().lower()
    matched: List[Tuple[Tuple[int, int, str], str]] = []
    for raw_key, raw_val in cookie_map.items():
        if not raw_val or not isinstance(raw_val, str):
            continue
        norm_key, domain = _normalize_cookie_domain(raw_key)
        if not domain:
            continue
        if host == domain or host.endswith("." + domain):
            sort_key = (len(domain), 0 if norm_key.startswith(".") else 1, norm_key)
            matched.append((sort_key, raw_val))
    if not matched:
        return ""
    matched.sort(key=lambda item: item[0])
    return merge_cookie_strings(*(val for _, val in matched))


def load_cookie_from_cookiecloud(target_host: str = "club.ugnas.com") -> Tuple[str, str]:
    """Read cookies from MoviePilot's built-in CookieCloud (v3 adapter first, v2 helper fallback)."""
    cookies_map: Optional[Dict[str, str]] = None
    msg = ""
    try:
        from app.adapters.external.cookiecloud import CookieCloudHelper as AdapterCookieCloudHelper

        helper = AdapterCookieCloudHelper(domain_resolver=lambda d: (d or "").strip().lower())
        cookies_map, msg = helper.download()
    except ImportError:
        try:
            from app.helper.cookiecloud import CookieCloudHelper as LegacyCookieCloudHelper

            helper = LegacyCookieCloudHelper()
            cookies_map, msg = helper.download()
        except Exception as exc:
            return "", f"CookieCloud 组件不可用: {exc}"
    except Exception as exc:
        return "", f"CookieCloud 读取失败: {exc}"

    if cookies_map is None:
        return "", msg or "CookieCloud 参数未配置或读取失败"
    if not isinstance(cookies_map, dict) or not cookies_map:
        return "", msg or "CookieCloud 返回为空"

    merged = extract_ugnas_cookie_from_map(cookies_map, target_host=target_host)
    if not merged:
        return "", f"CookieCloud 中未找到 {target_host} 相关 Cookie"
    if not has_auth_cookie(merged):
        return merged, f"CookieCloud 已命中 {target_host}，但缺少登录态 Cookie"
    return merged, "ok"


def resolve_cookie(
    cookie_source: str = "cookiecloud_first",
    manual_cookie: str = "",
    cc_loader: Optional[Callable[[], Tuple[str, str]]] = None,
) -> Tuple[str, str, str]:
    """Resolve effective Cookie string according to configured source priority.

    Returns (cookie_str, source_label, detail_message).
    """
    mode = (cookie_source or "cookiecloud_first").strip().lower()
    manual_clean = merge_cookie_strings(manual_cookie, ensure_bbrules=True) if (manual_cookie or "").strip() else ""
    loader = cc_loader or load_cookie_from_cookiecloud

    if mode == "manual_only":
        if manual_clean:
            return manual_clean, "手动 Cookie", "ok"
        return "", "手动 Cookie", "未填写手动 Cookie"

    if mode == "cookiecloud_only":
        cc_cookie, cc_msg = loader()
        if cc_cookie:
            return cc_cookie, "CookieCloud", cc_msg
        return "", "CookieCloud", cc_msg or "CookieCloud 无可用 Cookie"

    if mode == "manual_first":
        if manual_clean and has_auth_cookie(manual_clean):
            return manual_clean, "手动 Cookie", "ok"
        cc_cookie, cc_msg = loader()
        if cc_cookie and has_auth_cookie(cc_cookie):
            return cc_cookie, "CookieCloud(兜底)", cc_msg
        if manual_clean:
            return manual_clean, "手动 Cookie", "Cookie 未含明确 auth 标识，尝试校验"
        if cc_cookie:
            return cc_cookie, "CookieCloud(兜底)", cc_msg
        return "", "无可用凭证", cc_msg or "手动 Cookie 与 CookieCloud 均不可用"

    # Default: cookiecloud_first
    cc_cookie, cc_msg = loader()
    if cc_cookie and has_auth_cookie(cc_cookie):
        return cc_cookie, "CookieCloud", cc_msg
    if manual_clean and has_auth_cookie(manual_clean):
        return manual_clean, "手动 Cookie(兜底)", f"CookieCloud 回退手动（{cc_msg or '无登录态'}）"
    if cc_cookie:
        return cc_cookie, "CookieCloud", cc_msg
    if manual_clean:
        return manual_clean, "手动 Cookie(兜底)", cc_msg or "ok"
    return "", "无可用凭证", cc_msg or "CookieCloud 与手动 Cookie 均未配置"


def _is_logout_url(url: str) -> bool:
    low = (url or "").lower()
    return any(hint in low for hint in _LOGOUT_URL_HINTS)


def parse_checkin_page(html: str, final_url: str = "") -> CheckinPageState:
    """Parse UGNAS check-in HTML page into structured CheckinPageState."""
    text = html or ""
    if _is_logout_url(final_url):
        return CheckinPageState(
            logged_in=False,
            final_url=final_url,
            logout_reason="页面已跳转到登录页",
        )

    uid_match = _UID_RE.search(text)
    uid = uid_match.group(1) if uid_match else ""
    if uid == "0":
        return CheckinPageState(
            logged_in=False,
            uid="0",
            final_url=final_url,
            logout_reason="未登录状态（discuz_uid=0）",
        )

    has_checkin_dom = any(
        marker in text
        for marker in ("ugreen-checkin", "checkin-streak", "ugreen-checkin-submit", "今日已签到")
    )
    if not uid:
        for hint in _LOGOUT_TEXT_HINTS:
            if hint in text:
                return CheckinPageState(
                    logged_in=False,
                    final_url=final_url,
                    logout_reason=f"检测到未登录提示：{hint}",
                )
        if not has_checkin_dom:
            return CheckinPageState(
                logged_in=False,
                final_url=final_url,
                logout_reason="页面未包含签到模块，登录态可能已失效",
            )

    # Even when uid is non-zero or absent, guard against explicit Discuz login prompt without checkin UI
    if not has_checkin_dom:
        for hint in _LOGOUT_TEXT_HINTS:
            if hint in text:
                return CheckinPageState(
                    logged_in=False,
                    uid=uid,
                    final_url=final_url,
                    logout_reason=f"检测到未登录提示：{hint}",
                )

    username = ""
    um = _USERNAME_RE.search(text)
    if um:
        username = _strip_html(um.group(1))

    user_group = ""
    gm = _USERGROUP_RE.search(text)
    if gm:
        user_group = _strip_html(gm.group(1))

    credits: Optional[int] = None
    cm = _CREDITS_RE.search(text)
    if cm:
        try:
            credits = int(cm.group(1))
        except ValueError:
            credits = None

    streak: Optional[int] = None
    sm = _STREAK_STRONG_RE.search(text) or _STREAK_TEXT_RE.search(text)
    if sm:
        try:
            streak = int(sm.group(1))
        except ValueError:
            streak = None

    signed_today = bool(_DONE_BUTTON_RE.search(text)) or ("今日已签到" in text)
    if not signed_today and _SUBMIT_BUTTON_RE.search(text):
        signed_today = False

    formhash = ""
    for pat in (_FORMHASH_JS_RE, _FORMHASH_QUERY_RE, _FORMHASH_INPUT_RE):
        fm = pat.search(text)
        if fm:
            formhash = fm.group(1).strip()
            break

    month = ""
    mm = _MONTH_NAV_RE.search(text)
    if mm:
        month = mm.group(1).strip()

    calendar_days: List[CalendarDay] = []
    cal_m = _CALENDAR_DIV_RE.search(text)
    if cal_m:
        cal_html = cal_m.group(1)
        for attrs, inner in _SPAN_RE.findall(cal_html):
            cls_m = _ATTR_CLASS_RE.search(attrs)
            cls_tokens = set((cls_m.group(1) if cls_m else "").split())
            if "is-blank" in cls_tokens:
                continue
            day_m = _EM_DAY_RE.search(inner)
            if not day_m:
                continue
            day_num = int(day_m.group(1))
            signed_day = ("is-signed" in cls_tokens) or ("✓" in inner)
            is_today = "is-today" in cls_tokens
            title_m = _ATTR_TITLE_RE.search(attrs)
            reward_text = html_lib.unescape(title_m.group(1)).strip() if title_m else ""
            pts_m = _REWARD_POINTS_RE.search(reward_text)
            reward_pts = int(pts_m.group(1)) if pts_m else 0
            calendar_days.append(
                CalendarDay(
                    day=day_num,
                    signed=signed_day,
                    is_today=is_today,
                    reward_text=reward_text,
                    reward_points=reward_pts,
                )
            )

    return CheckinPageState(
        logged_in=True,
        uid=uid,
        username=username,
        user_group=user_group,
        credits=credits,
        streak=streak,
        signed_today=signed_today,
        formhash=formhash,
        month=month,
        calendar_days=calendar_days,
        final_url=final_url,
    )


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Capture redirects manually so session cookies and cross-host transitions are controlled."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[override]
        return None


class UGreenCheckinClient:
    """HTTP client executing real UGNAS check-in flow via Discuz plugin endpoint."""

    def __init__(
        self,
        cookie: str,
        base_url: str = DEFAULT_BASE_URL,
        proxy: str = "",
        timeout: int = 20,
        user_agent: str = DEFAULT_USER_AGENT,
        cookie_source: str = "",
        trust_env: bool = True,
    ) -> None:
        self.base_url = (base_url or DEFAULT_BASE_URL).rstrip("/")
        self.proxy = (proxy or "").strip()
        self.timeout = max(5, int(timeout))
        self.user_agent = user_agent or DEFAULT_USER_AGENT
        self.cookie_source = cookie_source
        self.trust_env = bool(trust_env)
        self._session_cookies: Dict[str, str] = parse_cookie_pairs(cookie)
        if self._session_cookies and "6LQh_2132_BBRules_ok" not in self._session_cookies:
            self._session_cookies["6LQh_2132_BBRules_ok"] = "1"
        self._base_host = urllib.parse.urlparse(self.base_url).netloc.split(":", 1)[0].lower()

    def _cookie_header(self) -> str:
        return "; ".join(f"{k}={v}" for k, v in self._session_cookies.items())

    def _is_same_site_host(self, url: str) -> bool:
        host = urllib.parse.urlparse(url).netloc.split(":", 1)[0].lower()
        if not host or host == self._base_host:
            return True
        return host.endswith(".ugnas.com") or host == "ugnas.com"

    def _ingest_set_cookies(self, headers: object, url: str) -> None:
        if not self._is_same_site_host(url):
            return
        raw_list: List[str] = []
        get_all = getattr(headers, "get_all", None)
        if callable(get_all):
            raw_list = get_all("Set-Cookie") or []
        elif isinstance(headers, dict):
            val = headers.get("Set-Cookie")
            if val:
                raw_list = [val]
        for entry in raw_list:
            first = str(entry).split(";", 1)[0].strip()
            if "=" not in first:
                continue
            name, value = first.split("=", 1)
            name = name.strip()
            value = value.strip()
            if not name:
                continue
            if value.lower() == "deleted":
                self._session_cookies.pop(name, None)
            else:
                self._session_cookies[name] = value

    def _request_via_requests(
        self,
        method: str,
        url: str,
        data: Optional[bytes],
        headers: Dict[str, str],
    ) -> Tuple[int, str, str]:
        try:
            import requests  # type: ignore
        except ImportError as exc:
            raise RuntimeError("SOCKS 代理需要 requests[socks] 支持") from exc

        sess = requests.Session()
        sess.trust_env = self.trust_env
        if self.proxy:
            sess.proxies = {"http": self.proxy, "https": self.proxy}
        req_headers = dict(headers)
        if self._session_cookies:
            req_headers["Cookie"] = self._cookie_header()
        resp = sess.request(
            method=method,
            url=url,
            data=data,
            headers=req_headers,
            timeout=self.timeout,
            allow_redirects=True,
        )
        for name, val in sess.cookies.items():
            if self._is_same_site_host(resp.url):
                self._session_cookies[name] = val
        return int(resp.status_code), str(resp.url), resp.text

    def _request(
        self,
        method: str,
        path_and_query: str,
        data: Optional[bytes] = None,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> Tuple[int, str, str]:
        url = f"{self.base_url}/{path_and_query.lstrip('/')}"
        headers: Dict[str, str] = {
            "User-Agent": self.user_agent,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,application/json,*/*;q=0.8",
            "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        }
        if extra_headers:
            headers.update(extra_headers)

        if self.proxy.lower().startswith("socks"):
            return self._request_via_requests(method, url, data, headers)

        handlers: List[urllib.request.BaseHandler] = [_NoRedirectHandler()]
        if self.proxy:
            handlers.append(urllib.request.ProxyHandler({"http": self.proxy, "https": self.proxy}))
        elif not self.trust_env:
            handlers.append(urllib.request.ProxyHandler({}))
        opener = urllib.request.build_opener(*handlers)

        cur_url = url
        cur_method = method.upper()
        cur_data = data
        for _ in range(6):
            req_headers = dict(headers)
            if self._session_cookies and self._is_same_site_host(cur_url):
                req_headers["Cookie"] = self._cookie_header()
            req = urllib.request.Request(cur_url, data=cur_data, headers=req_headers, method=cur_method)
            try:
                with opener.open(req, timeout=self.timeout) as resp:
                    self._ingest_set_cookies(resp.headers, cur_url)
                    body = resp.read().decode("utf-8", errors="replace")
                    return int(resp.status), cur_url, body
            except urllib.error.HTTPError as exc:
                self._ingest_set_cookies(exc.headers, cur_url)
                if exc.code in (301, 302, 303, 307, 308):
                    loc = exc.headers.get("Location") if exc.headers else None
                    if loc:
                        next_url = urllib.parse.urljoin(cur_url, loc)
                        if exc.code in (301, 302, 303) and cur_method == "POST":
                            cur_method = "GET"
                            cur_data = None
                            headers.pop("Content-Type", None)
                        cur_url = next_url
                        if _is_logout_url(cur_url):
                            return int(exc.code), cur_url, ""
                        continue
                body = exc.read().decode("utf-8", errors="replace")
                return int(exc.code), cur_url, body
        return 599, cur_url, "重定向次数过多"

    def fetch_state(self) -> CheckinPageState:
        """GET the check-in page and parse current status, formhash, credits, and calendar."""
        status, final_url, body = self._request("GET", "plugin.php?id=ugreen_checkin")
        if _is_logout_url(final_url):
            return CheckinPageState(
                logged_in=False,
                final_url=final_url,
                logout_reason="Cookie 已失效，页面跳转到登录页",
            )
        if status >= 500:
            raise RuntimeError(f"站点服务异常 HTTP {status}")
        if status >= 400:
            raise RuntimeError(f"请求签到页失败 HTTP {status}")
        return parse_checkin_page(body, final_url=final_url)

    def _result_from_state(
        self,
        *,
        status: str,
        message: str,
        state: CheckinPageState,
        credits_before: Optional[int] = None,
        reward_points: Optional[int] = None,
        attempts: int = 1,
    ) -> CheckinResult:
        credits_after = state.credits
        credits_delta: Optional[int] = None
        if credits_before is not None and credits_after is not None:
            credits_delta = credits_after - credits_before
        return CheckinResult(
            status=status,
            message=message,
            cookie_source=self.cookie_source,
            uid=state.uid,
            username=state.username,
            user_group=state.user_group,
            streak=state.streak,
            credits_before=credits_before,
            credits_after=credits_after,
            credits_delta=credits_delta,
            reward_points=reward_points,
            month=state.month,
            month_signed_days=state.month_signed_days,
            month_total_points=state.month_total_points,
            calendar_days=[d.to_dict() for d in state.calendar_days],
            checked_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            attempts=attempts,
        )

    def inspect(self) -> CheckinResult:
        """Read-only inspection of current login and check-in state (never POSTs)."""
        if not self._session_cookies:
            return CheckinResult(
                status="NO_COOKIE",
                message="未配置可用 Cookie",
                cookie_source=self.cookie_source,
                checked_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            )
        try:
            state = self.fetch_state()
        except Exception as exc:
            return CheckinResult(
                status="ERROR",
                message=f"查询签到页失败: {exc}",
                cookie_source=self.cookie_source,
                checked_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            )
        if not state.logged_in:
            return self._result_from_state(
                status="LOGIN_EXPIRED",
                message=state.logout_reason or "登录态已失效，请重新登录绿联社区",
                state=state,
            )
        if state.signed_today:
            return self._result_from_state(
                status="ALREADY_SIGNED",
                message=f"今日已签到，当前连续签到 {state.streak if state.streak is not None else '?'} 天",
                state=state,
                credits_before=state.credits,
                reward_points=state.today_reward_points,
            )
        return self._result_from_state(
            status="CHECK_OK",
            message="登录态有效，今日尚未签到",
            state=state,
            credits_before=state.credits,
        )

    def _post_sign(self, formhash: str) -> Tuple[int, str, str]:
        payload = urllib.parse.urlencode(
            {"checkinsubmit": "yes", "formhash": formhash}
        ).encode("utf-8")
        return self._request(
            "POST",
            "plugin.php?id=ugreen_checkin&action=sign",
            data=payload,
            extra_headers={
                "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
                "X-Requested-With": "XMLHttpRequest",
                "Origin": self.base_url,
                "Referer": f"{self.base_url}/plugin.php?id=ugreen_checkin",
                "Accept": "application/json, text/javascript, */*; q=0.01",
            },
        )

    def checkin(
        self,
        retry_count: int = 2,
        retry_interval: float = 30.0,
        stop_event: Optional[threading.Event] = None,
    ) -> CheckinResult:
        """Execute check-in with pre-check, POST sign, and mandatory post-GET verification."""
        if not self._session_cookies:
            return CheckinResult(
                status="NO_COOKIE",
                message="未获取到有效 Cookie，请启用 CookieCloud 同步或手动填写 Cookie",
                cookie_source=self.cookie_source,
                checked_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            )

        max_attempts = 1 + max(0, int(retry_count))
        last_error = "未知异常"

        for attempt in range(1, max_attempts + 1):
            try:
                pre_state = self.fetch_state()
                if not pre_state.logged_in:
                    return self._result_from_state(
                        status="LOGIN_EXPIRED",
                        message=pre_state.logout_reason or "登录态已失效，请重新登录绿联社区",
                        state=pre_state,
                        attempts=attempt,
                    )
                if pre_state.signed_today:
                    return self._result_from_state(
                        status="ALREADY_SIGNED",
                        message=f"今日已签到，当前连续签到 {pre_state.streak if pre_state.streak is not None else '?'} 天",
                        state=pre_state,
                        credits_before=pre_state.credits,
                        reward_points=pre_state.today_reward_points,
                        attempts=attempt,
                    )
                if not pre_state.formhash:
                    raise RuntimeError("未能从签到页提取 formhash")

                credits_before = pre_state.credits
                post_status, post_url, post_body = self._post_sign(pre_state.formhash)
                if _is_logout_url(post_url):
                    return self._result_from_state(
                        status="LOGIN_EXPIRED",
                        message="提交签到时被重定向到登录页，登录态已失效",
                        state=pre_state,
                        credits_before=credits_before,
                        attempts=attempt,
                    )
                if post_status >= 500:
                    raise RuntimeError(f"签到接口返回 HTTP {post_status}")
                if post_status >= 400:
                    raise RuntimeError(f"签到请求被拒绝 HTTP {post_status}")

                try:
                    resp_json = json.loads(post_body)
                except ValueError as exc:
                    if any(hint in post_body for hint in _LOGOUT_TEXT_HINTS):
                        return self._result_from_state(
                            status="LOGIN_EXPIRED",
                            message="签到响应提示登录态已失效",
                            state=pre_state,
                            credits_before=credits_before,
                            attempts=attempt,
                        )
                    raise RuntimeError(f"签到接口返回非 JSON 响应: {post_body[:160]}") from exc

                if not isinstance(resp_json, dict):
                    raise RuntimeError("签到接口 JSON 结构异常")

                api_ok = bool(resp_json.get("success"))
                api_msg = str(resp_json.get("message") or "").strip()

                if not api_ok:
                    if any(hint in api_msg for hint in ("登录", "失效", "过期")):
                        return self._result_from_state(
                            status="LOGIN_EXPIRED",
                            message=api_msg or "登录态已失效",
                            state=pre_state,
                            credits_before=credits_before,
                            attempts=attempt,
                        )
                    if "已签到" in api_msg:
                        post_state = self.fetch_state()
                        if post_state.logged_in and post_state.signed_today:
                            return self._result_from_state(
                                status="ALREADY_SIGNED",
                                message=api_msg,
                                state=post_state,
                                credits_before=credits_before,
                                reward_points=post_state.today_reward_points,
                                attempts=attempt,
                            )
                    raise RuntimeError(api_msg or "签到接口返回 success=false")

                # Mandatory post-GET verification: never assume success from POST alone
                post_state = self.fetch_state()
                if not post_state.logged_in:
                    return self._result_from_state(
                        status="LOGIN_EXPIRED",
                        message=post_state.logout_reason or "签到后复查发现登录态失效",
                        state=post_state,
                        credits_before=credits_before,
                        attempts=attempt,
                    )
                if not post_state.signed_today:
                    raise RuntimeError(
                        f"签到接口返回成功({api_msg or 'ok'})，但刷新签到页仍显示未签到"
                    )

                reward_pts = post_state.today_reward_points
                if reward_pts is None and api_msg:
                    pm = _REWARD_POINTS_RE.search(api_msg)
                    if pm:
                        reward_pts = int(pm.group(1))
                if (
                    reward_pts is None
                    and credits_before is not None
                    and post_state.credits is not None
                    and post_state.credits > credits_before
                ):
                    reward_pts = post_state.credits - credits_before

                return self._result_from_state(
                    status="SIGNED_OK",
                    message=api_msg or "签到成功",
                    state=post_state,
                    credits_before=credits_before,
                    reward_points=reward_pts,
                    attempts=attempt,
                )

            except Exception as exc:
                last_error = str(exc)
                if attempt < max_attempts:
                    wait_s = max(0.0, float(retry_interval))
                    if wait_s > 0:
                        if stop_event is not None:
                            if stop_event.wait(wait_s):
                                last_error = "插件已停止，取消重试"
                                break
                        else:
                            import time

                            time.sleep(wait_s)

        return CheckinResult(
            status="ERROR",
            message=last_error,
            cookie_source=self.cookie_source,
            checked_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            attempts=max_attempts,
        )
