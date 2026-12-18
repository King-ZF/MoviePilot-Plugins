"""Unit & local mock server integration tests for UGreenCheckin."""
from __future__ import annotations

import http.server
import json
import sys
import tempfile
import threading
import time
import types
import unittest
import urllib.parse
from pathlib import Path

# Provide minimal MoviePilot v2/v3 SDK stubs when running unit tests outside MP container
if "apscheduler" not in sys.modules:
    aps = types.ModuleType("apscheduler")
    aps_trig = types.ModuleType("apscheduler.triggers")
    aps_cron = types.ModuleType("apscheduler.triggers.cron")

    class _CronTrigger:
        @staticmethod
        def from_crontab(expr):
            return ("cron", expr)

    aps_cron.CronTrigger = _CronTrigger
    sys.modules["apscheduler"] = aps
    sys.modules["apscheduler.triggers"] = aps_trig
    sys.modules["apscheduler.triggers.cron"] = aps_cron

if "app" not in sys.modules:
    from enum import Enum

    app_m = types.ModuleType("app")
    schemas_m = types.ModuleType("app.schemas")
    types_m = types.ModuleType("app.schemas.types")

    class _EventType:
        WebhookMessage = "webhook.message"

    class _MessageType(Enum):
        Plugin = "插件"
        Organize = "整理入库"
        MediaServer = "媒体服务器"
        Download = "资源下载"
        Manual = "手动处理"
        Other = "其它"

    class _NotificationChannel(Enum):
        Wechat = "微信"
        Feishu = "飞书"
        Telegram = "Telegram"
        DingTalk = "钉钉"
        Slack = "Slack"
        Discord = "Discord"
        SynologyChat = "SynologyChat"
        VoceChat = "VoceChat"
        WebPush = "WebPush"

    types_m.EventType = _EventType
    types_m.MessageType = _MessageType
    types_m.NotificationChannel = _NotificationChannel
    schemas_m.WebhookEventInfo = object

    plugins_m = types.ModuleType("app.plugins")

    class _PluginBase:
        def get_data_path(self):
            return Path(tempfile.gettempdir()) / "ugreen_test_data"

        def get_data(self, k):
            return getattr(self, "_store", {}).get(k)

        def save_data(self, k, v):
            self._store = getattr(self, "_store", {})
            self._store[k] = v

        def update_config(self, cfg):
            self._cfg = cfg

        def post_message(self, **kwargs):
            pass

    plugins_m._PluginBase = _PluginBase

    sdk_m = types.ModuleType("app.sdk")
    sdk_ev = types.ModuleType("app.sdk.events")

    class _Event:
        def __init__(self, event_data=None):
            self.event_data = event_data

    class _EventManager:
        @staticmethod
        def register(etype):
            def dec(fn):
                return fn

            return dec

    sdk_ev.Event = _Event
    sdk_ev.eventmanager = _EventManager()

    sdk_log = types.ModuleType("app.sdk.logging")

    class _Logger:
        def __init__(self):
            self.records = []

        def info(self, msg):
            self.records.append(("INFO", str(msg)))

        def warning(self, msg):
            self.records.append(("WARN", str(msg)))

        def error(self, msg):
            self.records.append(("ERROR", str(msg)))

    sdk_log.logger = _Logger()
    app_m.schemas = schemas_m
    sys.modules["app"] = app_m
    sys.modules["app.schemas"] = schemas_m
    sys.modules["app.schemas.types"] = types_m
    sys.modules["app.plugins"] = plugins_m
    sys.modules["app.sdk"] = sdk_m
    sys.modules["app.sdk.events"] = sdk_ev
    sys.modules["app.sdk.logging"] = sdk_log

if "app.schemas.message" not in sys.modules:
    msg_m = types.ModuleType("app.schemas.message")

    class _NotificationBlock:
        def __init__(self, title=None, text=None):
            self.title = title
            self.text = text

    class _NotificationContent:
        def __init__(self, title=None, blocks=None):
            self.title = title
            self.blocks = blocks or []

    msg_m.NotificationBlock = _NotificationBlock
    msg_m.NotificationContent = _NotificationContent
    sys.modules["app.schemas.message"] = msg_m
    sys.modules["app.schemas"].message = msg_m

ROOT = Path(__file__).resolve().parents[1] / "plugins.v2"
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import ugreencheckin as ugc_mod  # noqa: E402
from ugreencheckin import UGreenCheckin, generate_random_default_cron  # noqa: E402
from ugreencheckin.client import (  # noqa: E402
    UGreenCheckinClient,
    extract_ugnas_cookie_from_map,
    merge_cookie_strings,
    parse_checkin_page,
    resolve_cookie,
)


def make_checkin_html(
    *,
    uid: str = "10001",
    username: str = "TestUser",
    user_group: str = "体验达人",
    credits: int = 100,
    streak: int = 2,
    signed_today: bool = False,
    formhash: str = "a1b2c3d4",
    month: str = "2026-12",
    today_day: int = 18,
    today_reward: int = 1,
) -> str:
    """Build synthetic Discuz ugreen_checkin HTML matching real site DOM structure."""
    if signed_today:
        btn_html = '<button type="button" class="ugreen-checkin-button is-done" disabled>今日已签到</button>'
    else:
        btn_html = '<button type="button" id="ugreen-checkin-submit" class="ugreen-checkin-button">立即签到</button>'

    cal_spans = ['<span class="is-blank"></span>']
    for day in range(1, 32):
        if day < today_day:
            if day == 12:
                cal_spans.append('<span class="is-signed" title="获得 6 积分"><em>12</em><i>✓</i></span>')
            elif day in (5, 16):
                cal_spans.append(f'<span class="" title=""><em>{day}</em></span>')
            else:
                cal_spans.append(f'<span class="is-signed" title="获得 1 积分"><em>{day}</em><i>✓</i></span>')
        elif day == today_day:
            if signed_today:
                cal_spans.append(
                    f'<span class="is-signed is-today" title="获得 {today_reward} 积分"><em>{day}</em><i>✓</i></span>'
                )
            else:
                cal_spans.append(f'<span class="is-today" title=""><em>{day}</em></span>')
        else:
            cal_spans.append(f'<span class="" title=""><em>{day}</em></span>')

    return f"""<!DOCTYPE html>
<html>
<head><title>签到打卡 - 绿联NAS私有云社区</title>
<script>var discuz_uid = '{uid}', cookiepre = '6LQh_2132_';</script>
</head>
<body>
<div class="kmuser"><a href="home.php?mod=space&amp;uid={uid}" class="kmname">{username}</a></div>
<div class="kmtxt">
  <a href="home.php?mod=spacecp&amp;ac=usergroup"><font color="#CC33CC">{user_group}</font></a>
  <a href="home.php?mod=spacecp&amp;ac=credit&amp;showcredit=1">积分: {credits}</a>
</div>
<div class="ugreen-checkin-page wp">
  <div class="ugreen-checkin-card">
    <div class="ugreen-checkin-hero">
      <div>
        <h1>签到打卡</h1>
        <p>已连续签到 <strong id="checkin-streak">{streak}</strong> 天</p>
      </div>
      {btn_html}
    </div>
    <div class="ugreen-checkin-month-nav">
      <a href="plugin.php?id=ugreen_checkin&amp;month=2026-11">‹</a>
      <strong>{month}</strong>
      <a href="plugin.php?id=ugreen_checkin&amp;month=2027-01">›</a>
    </div>
    <div class="ugreen-checkin-calendar">{''.join(cal_spans)}</div>
  </div>
</div>
<script>
(function() {{
  var button = document.getElementById('ugreen-checkin-submit');
  if (!button) return;
  button.addEventListener('click', function() {{
    var body = 'checkinsubmit=yes&formhash=' + encodeURIComponent('{formhash}');
    fetch('plugin.php?id=ugreen_checkin&action=sign', {{ method: 'POST', body: body }});
  }});
}})();
</script>
</body>
</html>"""


class _MockUGNASState:
    def __init__(self) -> None:
        self.scenario = "normal_unsigned"
        self.signed_today = False
        self.streak = 2
        self.credits = 100
        self.formhash = "a1b2c3d4"
        self.fail_post_once = False
        self.get_count = 0
        self.post_count = 0
        self.last_post_form = {}
        self.last_post_headers = {}
        self.false_positive_no_flip = False


class _MockServer:
    def __init__(self, state: _MockUGNASState) -> None:
        self.state = state

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):  # noqa: A002
                pass

            def do_GET(self_h):  # noqa: N802
                parsed = urllib.parse.urlparse(self_h.path)
                if parsed.path == "/account/login":
                    self_h.send_response(200)
                    self_h.send_header("Content-Type", "text/html; charset=utf-8")
                    self_h.end_headers()
                    self_h.wfile.write("<html><title>登录 UGREEN 账号</title><body>登录 UGREEN 账号</body></html>".encode("utf-8"))
                    return

                state.get_count += 1
                if state.scenario == "redirect_login":
                    self_h.send_response(302)
                    self_h.send_header("Location", "/account/login")
                    self_h.end_headers()
                    return

                if state.scenario == "uid_zero":
                    body = "<html><script>var discuz_uid = '0';</script><div>请先登录</div></html>"
                else:
                    body = make_checkin_html(
                        credits=state.credits,
                        streak=state.streak,
                        signed_today=state.signed_today,
                        formhash=state.formhash,
                    )
                self_h.send_response(200)
                self_h.send_header("Content-Type", "text/html; charset=utf-8")
                self_h.send_header("Set-Cookie", "6LQh_2132_sid=MockSid01; Path=/")
                self_h.end_headers()
                self_h.wfile.write(body.encode("utf-8"))

            def do_POST(self_h):  # noqa: N802
                state.post_count += 1
                length = int(self_h.headers.get("Content-Length") or 0)
                raw = self_h.rfile.read(length).decode("utf-8")
                state.last_post_form = dict(urllib.parse.parse_qsl(raw))
                state.last_post_headers = {k.lower(): v for k, v in self_h.headers.items()}

                if state.fail_post_once:
                    state.fail_post_once = False
                    self_h.send_response(502)
                    self_h.end_headers()
                    self_h.wfile.write(b"Bad Gateway")
                    return

                if state.scenario == "already_race":
                    resp = {"success": False, "message": "今日已签到"}
                    state.signed_today = True
                    self_h.send_response(200)
                    self_h.send_header("Content-Type", "application/json; charset=utf-8")
                    self_h.end_headers()
                    self_h.wfile.write(json.dumps(resp, ensure_ascii=False).encode("utf-8"))
                    return

                if not state.false_positive_no_flip:
                    state.signed_today = True
                    state.streak += 1
                    state.credits += 1

                self_h.send_response(200)
                self_h.send_header("Content-Type", "application/json; charset=utf-8")
                self_h.end_headers()
                self_h.wfile.write(
                    json.dumps({"success": True, "message": "签到成功，获得 1 积分"}, ensure_ascii=False).encode("utf-8")
                )

        self._httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._httpd.server_address[1]
        self.base_url = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._httpd.shutdown()
        self._httpd.server_close()


class TestUGreenParserAndCookies(unittest.TestCase):
    def test_parse_signed_and_unsigned_pages(self):
        signed_html = make_checkin_html(
            uid="10001",
            username="TestUser",
            user_group="社区体验官",
            credits=2321,
            streak=7,
            signed_today=True,
            today_day=18,
            today_reward=1,
        )
        st = parse_checkin_page(signed_html, final_url="https://club.ugnas.com/plugin.php?id=ugreen_checkin")
        self.assertTrue(st.logged_in)
        self.assertEqual(st.uid, "10001")
        self.assertEqual(st.username, "TestUser")
        self.assertEqual(st.user_group, "社区体验官")
        self.assertEqual(st.credits, 2321)
        self.assertEqual(st.streak, 7)
        self.assertTrue(st.signed_today)
        self.assertEqual(st.formhash, "a1b2c3d4")
        self.assertEqual(st.month, "2026-12")
        self.assertEqual(len(st.calendar_days), 31)
        self.assertEqual(st.month_signed_days, 16)
        self.assertEqual(st.month_total_points, 21)
        self.assertEqual(st.today_reward_points, 1)

        unsigned_html = make_checkin_html(signed_today=False, formhash="deadbeef")
        st2 = parse_checkin_page(unsigned_html)
        self.assertTrue(st2.logged_in)
        self.assertFalse(st2.signed_today)
        self.assertEqual(st2.formhash, "deadbeef")
        self.assertEqual(st2.month_signed_days, 15)

    def test_parse_logged_out_variants(self):
        st_url = parse_checkin_page("<html></html>", final_url="https://web.ugnas.com/account/login/#/login")
        self.assertFalse(st_url.logged_in)

        st_uid0 = parse_checkin_page("<script>var discuz_uid = '0';</script>")
        self.assertFalse(st_uid0.logged_in)

        st_prompt = parse_checkin_page("<html><body>您尚未登录，请先登录</body></html>")
        self.assertFalse(st_prompt.logged_in)

    def test_cookie_merge_and_subdomain_precedence(self):
        cookie_map = {
            "other.example.com": "6LQh_2132_auth=wrong_site",
            "club.ugnas.com": "6LQh_2132_auth=specific_auth; 6LQh_2132_sid=S3",
            ".ugnas.com": "ugnas_global=1; 6LQh_2132_auth=broad_auth; 6LQh_2132_saltkey=K1",
            ".club.ugnas.com": "6LQh_2132_sid=S2",
        }
        merged = extract_ugnas_cookie_from_map(cookie_map, target_host="club.ugnas.com")
        self.assertIn("6LQh_2132_auth=specific_auth", merged)
        self.assertIn("6LQh_2132_saltkey=K1", merged)
        self.assertIn("6LQh_2132_sid=S3", merged)
        self.assertIn("ugnas_global=1", merged)
        self.assertIn("6LQh_2132_BBRules_ok=1", merged)
        self.assertNotIn("wrong_site", merged)
        self.assertNotIn("broad_auth", merged)

        manual_merged = merge_cookie_strings("Cookie: 6LQh_2132_auth=abc;\n6LQh_2132_saltkey=xyz")
        self.assertEqual(manual_merged, "6LQh_2132_auth=abc; 6LQh_2132_saltkey=xyz; 6LQh_2132_BBRules_ok=1")

    def test_resolve_cookie_four_strategies(self):
        cc_auth = "6LQh_2132_auth=cc_token"
        cc_anon = "6LQh_2132_saltkey=anon_only"
        man_auth = "6LQh_2132_auth=manual_token"

        ck, src, _ = resolve_cookie("cookiecloud_first", man_auth, cc_loader=lambda: (cc_auth, "ok"))
        self.assertEqual(src, "CookieCloud")
        self.assertIn("cc_token", ck)

        # Fallback to manual when CookieCloud lacks auth or is empty
        ck, src, _ = resolve_cookie("cookiecloud_first", man_auth, cc_loader=lambda: (cc_anon, "missing auth"))
        self.assertIn("手动", src)
        self.assertIn("manual_token", ck)

        ck, src, _ = resolve_cookie("manual_first", man_auth, cc_loader=lambda: (cc_auth, "ok"))
        self.assertEqual(src, "手动 Cookie")
        self.assertIn("manual_token", ck)

        ck, src, _ = resolve_cookie("cookiecloud_only", man_auth, cc_loader=lambda: ("", "empty"))
        self.assertEqual(ck, "")

        ck, src, _ = resolve_cookie("manual_only", "", cc_loader=lambda: (cc_auth, "ok"))
        self.assertEqual(ck, "")


class TestUGreenMockServerE2E(unittest.TestCase):
    def test_real_checkin_and_post_verification(self):
        state = _MockUGNASState()
        with _MockServer(state) as srv:
            client = UGreenCheckinClient(
                cookie="6LQh_2132_auth=FAKE_AUTH_001; 6LQh_2132_saltkey=FAKE_SALT",
                base_url=srv.base_url,
                cookie_source="CookieCloud",
                trust_env=False,
            )
            res = client.checkin(retry_count=1, retry_interval=0)

        self.assertEqual(res.status, "SIGNED_OK")
        self.assertEqual(state.get_count, 2)  # pre-GET + mandatory post-GET verification
        self.assertEqual(state.post_count, 1)
        self.assertEqual(state.last_post_form, {"checkinsubmit": "yes", "formhash": "a1b2c3d4"})
        self.assertEqual(state.last_post_headers.get("x-requested-with"), "XMLHttpRequest")
        self.assertIn("6LQh_2132_sid=MockSid01", state.last_post_headers.get("cookie", ""))
        self.assertEqual(res.streak, 3)
        self.assertEqual(res.credits_before, 100)
        self.assertEqual(res.credits_after, 101)
        self.assertEqual(res.credits_delta, 1)
        self.assertEqual(res.reward_points, 1)

    def test_already_signed_idempotent_zero_post(self):
        state = _MockUGNASState()
        state.signed_today = True
        with _MockServer(state) as srv:
            client = UGreenCheckinClient(
                cookie="6LQh_2132_auth=FAKE_AUTH_002",
                base_url=srv.base_url,
                trust_env=False,
            )
            res = client.checkin(retry_count=2, retry_interval=0)

        self.assertEqual(res.status, "ALREADY_SIGNED")
        self.assertEqual(state.get_count, 1)
        self.assertEqual(state.post_count, 0)

    def test_login_expired_no_retry_no_post(self):
        state = _MockUGNASState()
        state.scenario = "redirect_login"
        with _MockServer(state) as srv:
            client = UGreenCheckinClient(
                cookie="6LQh_2132_auth=EXPIRED",
                base_url=srv.base_url,
                trust_env=False,
            )
            res = client.checkin(retry_count=3, retry_interval=0)

        self.assertEqual(res.status, "LOGIN_EXPIRED")
        self.assertEqual(res.attempts, 1)
        self.assertEqual(state.post_count, 0)

    def test_transient_502_retries_and_succeeds(self):
        state = _MockUGNASState()
        state.fail_post_once = True
        with _MockServer(state) as srv:
            client = UGreenCheckinClient(
                cookie="6LQh_2132_auth=FAKE_AUTH_003",
                base_url=srv.base_url,
                trust_env=False,
            )
            res = client.checkin(retry_count=2, retry_interval=0)

        self.assertEqual(res.status, "SIGNED_OK")
        self.assertEqual(res.attempts, 2)
        self.assertEqual(state.post_count, 2)

    def test_false_positive_guard_when_post_get_stays_unsigned(self):
        state = _MockUGNASState()
        state.false_positive_no_flip = True
        with _MockServer(state) as srv:
            client = UGreenCheckinClient(
                cookie="6LQh_2132_auth=FAKE_AUTH_004",
                base_url=srv.base_url,
                trust_env=False,
            )
            res = client.checkin(retry_count=0, retry_interval=0)

        self.assertEqual(res.status, "ERROR")
        self.assertIn("未签到", res.message)

    def test_already_signed_race_and_inspect_only(self):
        state = _MockUGNASState()
        with _MockServer(state) as srv:
            client = UGreenCheckinClient(
                cookie="6LQh_2132_auth=FAKE_AUTH_005",
                base_url=srv.base_url,
                trust_env=False,
            )
            ins = client.inspect()
            self.assertEqual(ins.status, "CHECK_OK")
            self.assertEqual(state.post_count, 0)

            state.scenario = "already_race"
            res = client.checkin(retry_count=0, retry_interval=0)
            self.assertEqual(res.status, "ALREADY_SIGNED")


class TestUGreenPluginLifecycleAndSecurity(unittest.TestCase):
    def test_defaults_service_form_page_and_no_secret_leak(self):
        secret_cookie_val = "FAKE_SECRET_AUTH_TOKEN_XYZ987"
        state = _MockUGNASState()
        sent_messages = []

        with _MockServer(state) as srv:
            plugin = UGreenCheckin()
            plugin._base_url = srv.base_url
            plugin._trust_env = False
            plugin._cookiecloud_loader = lambda: (f"6LQh_2132_auth={secret_cookie_val}", "ok")
            plugin.post_message = lambda **kw: sent_messages.append(kw)

            form, defaults = plugin.get_form()
            cron_parts = defaults["cron"].split()
            self.assertEqual(len(cron_parts), 5)
            self.assertEqual(cron_parts[2:], ["*", "*", "*"])
            cron_min = int(cron_parts[1]) * 60 + int(cron_parts[0])
            self.assertGreaterEqual(cron_min, 13)
            self.assertLessEqual(cron_min, 5 * 60 + 45)
            # Subsequent get_form() keeps the exact same generated default cron
            _, defaults2 = plugin.get_form()
            self.assertEqual(defaults2["cron"], defaults["cron"])
            self.assertEqual(defaults["cookie_source"], "cookiecloud_first")
            self.assertEqual(defaults["random_delay_max"], 180)
            self.assertTrue(form)

            # Empty dashboard renders cleanly
            empty_page = plugin.get_page()
            self.assertTrue(empty_page)

            # Disabled -> no scheduled services
            plugin.init_plugin({"enabled": False})
            self.assertEqual(plugin.get_service(), [])

            # Enabled -> registers 10 0 * * * job
            plugin.init_plugin(
                {
                    "enabled": True,
                    "notify": True,
                    "notify_channel": "Wechat",
                    "notify_mtype": "Plugin",
                    "cron": "10 0 * * *",
                    "retry_count": 1,
                    "retry_interval": 0,
                }
            )
            services = plugin.get_service()
            self.assertEqual(len(services), 1)
            self.assertEqual(services[0]["id"], "UGreenCheckin_daily")
            self.assertEqual(services[0]["trigger"], ("cron", "10 0 * * *"))

            out = plugin.run_checkin(check_only=False, is_manual=False)
            self.assertEqual(out["status"], "SIGNED_OK")
            self.assertEqual(out["streak"], 3)
            self.assertEqual(out["credits_after"], 101)

            # Populated dashboard renders overview, monthly calendar, and history
            pop_page = plugin.get_page()
            self.assertEqual(len(pop_page), 3)
            pop_dump = json.dumps(pop_page, ensure_ascii=False)
            self.assertIn("官方签到月历", pop_dump)
            self.assertIn("历史签到记录", pop_dump)
            self.assertNotIn(secret_cookie_val, pop_dump)

            # Targeted notification verification + no raw markdown '**' in plain text
            self.assertEqual(len(sent_messages), 1)
            msg = sent_messages[0]
            self.assertEqual(msg["channel"].name, "Wechat")
            self.assertEqual(msg["mtype"].name, "Plugin")
            self.assertNotIn("**", msg["text"])
            self.assertIsNotNone(msg.get("rich_content"))
            self.assertNotIn(secret_cookie_val, msg["text"])

            # Verify stored data & logs do not contain secret cookie
            stored_dump = json.dumps(
                {"last_state": plugin.get_data("last_state"), "history": plugin.get_data("history")},
                ensure_ascii=False,
            )
            self.assertNotIn(secret_cookie_val, stored_dump)
            log_records = getattr(ugc_mod.logger, "records", [])
            for _, lmsg in log_records:
                self.assertNotIn(secret_cookie_val, lmsg)

            # clear_history resets switch & wipes storage without altering default_cron
            saved_default_cron = plugin.get_data("default_cron")
            plugin.init_plugin({"enabled": True, "clear_history": True})
            self.assertEqual(plugin._cfg["clear_history"], False)
            self.assertEqual(plugin.get_data("history"), [])
            self.assertEqual(plugin.get_data("last_state"), {})
            self.assertEqual(plugin.get_data("default_cron"), saved_default_cron)

    def test_random_default_cron_bounds_stability_and_explicit_override(self):
        generated = [generate_random_default_cron() for _ in range(200)]
        for expr in generated:
            parts = expr.split()
            self.assertEqual(len(parts), 5)
            self.assertEqual(parts[2:], ["*", "*", "*"])
            minute, hour = int(parts[0]), int(parts[1])
            self.assertTrue(0 <= minute <= 59)
            self.assertTrue(0 <= hour <= 5)
            total_min = hour * 60 + minute
            self.assertGreaterEqual(total_min, 13)
            self.assertLessEqual(total_min, 5 * 60 + 45)
        self.assertGreater(len(set(generated)), 20)

        # Fresh instance generates and persists one random cron; missing cron falls back to it
        plugin = UGreenCheckin()
        _, d1 = plugin.get_form()
        _, d2 = plugin.get_form()
        self.assertEqual(d1["cron"], d2["cron"])
        plugin.init_plugin({"enabled": True})
        svc = plugin.get_service()
        self.assertEqual(len(svc), 1)
        self.assertEqual(svc[0]["trigger"], ("cron", d1["cron"]))

        # Explicit user cron overrides persisted default without losing persisted default_cron
        plugin.init_plugin({"enabled": True, "cron": "10 0 * * *"})
        svc_override = plugin.get_service()
        self.assertEqual(svc_override[0]["trigger"], ("cron", "10 0 * * *"))
        self.assertEqual(plugin.get_data("default_cron"), d1["cron"])

    def test_notify_mode_filtering_and_stop_interrupts_jitter(self):
        state = _MockUGNASState()
        state.signed_today = True
        sent = []

        with _MockServer(state) as srv:
            plugin = UGreenCheckin()
            plugin._base_url = srv.base_url
            plugin._trust_env = False
            plugin._cookiecloud_loader = lambda: ("6LQh_2132_auth=FAKE_AUTH", "ok")
            plugin.post_message = lambda **kw: sent.append(kw)

            # on_sign_or_error suppresses scheduled ALREADY_SIGNED notification
            plugin.init_plugin({"enabled": True, "notify": True, "notify_mode": "on_sign_or_error"})
            res = plugin.run_checkin(check_only=False, is_manual=False)
            self.assertEqual(res["status"], "ALREADY_SIGNED")
            self.assertEqual(len(sent), 0)

            # Manual trigger still notifies even when ALREADY_SIGNED
            plugin.run_checkin(check_only=False, is_manual=True)
            self.assertEqual(len(sent), 1)

            # stop_service interrupts pending scheduled jitter immediately
            plugin.init_plugin({"enabled": True, "random_delay_max": 10})
            result_box = []
            t = threading.Thread(target=lambda: result_box.append(plugin.run_scheduled_checkin()), daemon=True)
            t0 = time.monotonic()
            t.start()
            time.sleep(0.05)
            plugin.stop_service()
            t.join(timeout=2.0)
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 1.5)
            self.assertEqual(result_box[0]["status"], "CANCELLED")


if __name__ == "__main__":
    unittest.main()
