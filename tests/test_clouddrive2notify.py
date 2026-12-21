"""Unit & local mock gRPC-Web server integration tests for CloudDrive2Notify."""
from __future__ import annotations

import http.server
import struct
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path

# ---------------------------------------------------------------------------
# Defensive MoviePilot v2/v3 SDK stubs (safe when run alongside other tests)
# ---------------------------------------------------------------------------
if "apscheduler" not in sys.modules:
    aps = types.ModuleType("apscheduler")
    aps_trig = types.ModuleType("apscheduler.triggers")
    aps_cron = types.ModuleType("apscheduler.triggers.cron")

    class _CronTrigger:
        @staticmethod
        def from_crontab(expr):
            if expr == "INVALID":
                raise ValueError("invalid cron")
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

    types_m.MessageType = _MessageType
    types_m.NotificationChannel = _NotificationChannel
    plugins_m = types.ModuleType("app.plugins")

    class _PluginBase:
        def get_data_path(self):
            return Path(tempfile.gettempdir()) / "cd2notify_test_data"

        def get_data(self, k):
            return getattr(self, "_store", {}).get(k)

        def save_data(self, k, v):
            self._store = getattr(self, "_store", {})
            self._store[k] = v

        def update_config(self, cfg):
            self._cfg = cfg

        def post_message(self, **kwargs):
            return True

    plugins_m._PluginBase = _PluginBase

    sdk_m = types.ModuleType("app.sdk")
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
    sys.modules["app.sdk.logging"] = sdk_log

# Ensure attributes required by CloudDrive2Notify exist even if another test file registered stubs first
_schemas_mod = sys.modules["app.schemas"]
if not hasattr(_schemas_mod, "Response"):
    class _Response:
        def __init__(self, success: bool = True, message: str = "", data=None):
            self.success = success
            self.message = message
            self.data = data

    _schemas_mod.Response = _Response

if "app.core.config" not in sys.modules:
    core_m = sys.modules.setdefault("app.core", types.ModuleType("app.core"))
    cfg_m = types.ModuleType("app.core.config")

    class _Settings:
        API_TOKEN = "mp-system-token-test"

    cfg_m.settings = _Settings()
    core_m.config = cfg_m
    sys.modules["app.core.config"] = cfg_m

if "app.schemas.message" not in sys.modules:
    msg_m = types.ModuleType("app.schemas.message")

    class _NotificationBlock:
        def __init__(self, title=None, text=None):
            self.title = title
            self.text = text

    class _NotificationContent:
        def __init__(self, title=None, blocks=None):
            self.title = title
            self.blocks = list(blocks or [])

    msg_m.NotificationBlock = _NotificationBlock
    msg_m.NotificationContent = _NotificationContent
    sys.modules["app.schemas.message"] = msg_m

if "app.schemas.types" in sys.modules:
    _types_mod = sys.modules["app.schemas.types"]
    if not hasattr(_types_mod, "MessageType"):
        from enum import Enum

        class _MessageTypeFallback(Enum):
            Plugin = "插件"
            Organize = "整理入库"
            MediaServer = "媒体服务器"
            Download = "资源下载"
            Manual = "手动处理"
            Other = "其它"

        _types_mod.MessageType = _MessageTypeFallback

if "pydantic" not in sys.modules:
    pyd_m = types.ModuleType("pydantic")

    class _FieldDef:
        def __init__(self, default=None, default_factory=None):
            self.default = default
            self.default_factory = default_factory

    class _BaseModel:
        def __init__(self, **kwargs):
            for k, v in self.__class__.__dict__.items():
                if k.startswith("_") or callable(v):
                    continue
                if isinstance(v, _FieldDef):
                    setattr(self, k, v.default_factory() if v.default_factory is not None else v.default)
                else:
                    setattr(self, k, v)
            for cls in reversed(self.__class__.__mro__):
                for name in getattr(cls, "__annotations__", {}):
                    if name in kwargs:
                        setattr(self, name, kwargs[name])
                    elif not hasattr(self, name):
                        setattr(self, name, None)
            for k, v in kwargs.items():
                setattr(self, k, v)

    def _Field(default=None, default_factory=None, **kwargs):
        return _FieldDef(default=default, default_factory=default_factory)

    pyd_m.BaseModel = _BaseModel
    pyd_m.Field = _Field
    sys.modules["pydantic"] = pyd_m

# Make plugins.v2 importable
REPO_ROOT = Path(__file__).resolve().parents[1]
PLUGINS_DIR = REPO_ROOT / "plugins.v2"
if str(PLUGINS_DIR) not in sys.path:
    sys.path.insert(0, str(PLUGINS_DIR))

from clouddrive2notify import CloudDrive2Notify, _format_health_alerts  # noqa: E402
from clouddrive2notify.aggregator import FileEventAggregator  # noqa: E402
from clouddrive2notify.filter_engine import (  # noqa: E402
    FilterConfig,
    denoise_batch,
    filter_incoming_events,
    match_pattern,
    parse_pattern_lines,
)
from clouddrive2notify.grpc_web import (  # noqa: E402
    CD2GrpcError,
    CD2GrpcWebClient,
    decode_fields,
    encode_field_bool,
    encode_field_bytes,
    encode_field_string,
    encode_field_varint,
    frame_grpc_web_request,
    parse_grpc_web_response,
    render_webhook_toml,
)
from clouddrive2notify.models import (  # noqa: E402
    CD2FileChangeItem,
    CD2FileNotifyRequest,
    CD2MountChangeItem,
    CD2MountNotifyRequest,
    NormalizedFileEvent,
    normalize_file_item,
    normalize_mount_item,
)
from clouddrive2notify.monitor import (  # noqa: E402
    CD2HealthMonitor,
    MonitorConfig,
    humanize_cd2_error,
    short_display_name,
)


def _frame_response(payload: bytes, status: int = 0, message: str = "") -> bytes:
    data_frame = b"\x00" + struct.pack(">I", len(payload)) + payload
    trailer_lines = [f"grpc-status:{status}"]
    if message:
        trailer_lines.append(f"grpc-message:{message}")
    trailer_bytes = ("\r\n".join(trailer_lines) + "\r\n").encode("utf-8")
    trailer_frame = b"\x80" + struct.pack(">I", len(trailer_bytes)) + trailer_bytes
    return data_frame + trailer_frame


class _MockCD2Server:
    """In-memory gRPC-Web mock implementing CloudDriveFileSrv endpoints."""

    def __init__(self) -> None:
        self.webhooks = {}  # fileName -> (content, isValid)
        self.upload_pages = []
        self.mounts = []
        self.backups = []
        self.runtime = ("CloudDrive2", "1.2.4", "1.2.4", "linux x86_64")
        self.calls = []
        self.fail_runtime = False
        self.auth_token = "test-agent-token"
        self.server = None
        self.thread = None

    def start(self) -> str:
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                return

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or "0")
                raw = self.rfile.read(length)
                auth = self.headers.get("Authorization", "")
                if parent.auth_token and auth != f"Bearer {parent.auth_token}":
                    self._send_grpc(_frame_response(b"", status=16, message="unauthenticated"))
                    return

                # Unwrap single gRPC-Web frame
                body = b""
                if len(raw) >= 5:
                    msg_len = struct.unpack(">I", raw[1:5])[0]
                    body = raw[5 : 5 + msg_len]

                method = self.path.rsplit("/", 1)[-1]
                parent.calls.append((method, body))

                if method == "GetRuntimeInfo":
                    if parent.fail_runtime:
                        self._send_grpc(_frame_response(b"", status=14, message="unavailable"))
                        return
                    p = (
                        encode_field_string(1, parent.runtime[0])
                        + encode_field_string(2, parent.runtime[1])
                        + encode_field_string(3, parent.runtime[2])
                        + encode_field_string(4, parent.runtime[3])
                    )
                    self._send_grpc(_frame_response(p))
                elif method == "GetWebhookConfigs":
                    out = b""
                    for fname, (content, is_valid) in parent.webhooks.items():
                        info = (
                            encode_field_string(1, fname)
                            + encode_field_string(2, content)
                            + encode_field_bool(3, is_valid)
                        )
                        out += encode_field_bytes(1, info)
                    self._send_grpc(_frame_response(out))
                elif method in ("AddWebhookConfig", "ChangeWebhookConfig"):
                    f = decode_fields(body)
                    fname = f.get(1, [(2, b"")])[0][1].decode("utf-8")
                    content = f.get(2, [(2, b"")])[0][1].decode("utf-8")
                    stem = fname[:-5] if fname.endswith(".toml") else fname
                    is_valid = "[global_params]" in content
                    parent.webhooks[stem] = (content, is_valid)
                    self._send_grpc(_frame_response(b""))
                elif method == "GetMountPoints":
                    out = b""
                    for mp in parent.mounts:
                        entry = (
                            encode_field_string(1, mp["mount_point"])
                            + encode_field_string(2, mp.get("source_dir", ""))
                            + encode_field_bool(5, mp.get("auto_mount", True))
                            + encode_field_bool(9, mp.get("is_mounted", True))
                            + encode_field_string(10, mp.get("fail_reason", ""))
                        )
                        out += encode_field_bytes(1, entry)
                    self._send_grpc(_frame_response(out))
                elif method == "GetUploadFileList":
                    f = decode_fields(body)
                    # Assert plugin never relies on getAll=true
                    if 1 in f and f[1][0][1] == 1:
                        self._send_grpc(_frame_response(b"", status=3, message="getAll unsupported"))
                        return
                    page = f.get(3, [(0, 0)])[0][1]
                    total = sum(len(pg) for pg in parent.upload_pages)
                    items = parent.upload_pages[page] if page < len(parent.upload_pages) else []
                    out = encode_field_varint(1, total)
                    for item in items:
                        entry = (
                            encode_field_string(1, item["key"])
                            + encode_field_string(2, item["dest_path"])
                            + encode_field_varint(3, item.get("size", 1024))
                            + encode_field_varint(4, item.get("transferred", 0))
                            + encode_field_string(5, item.get("status", ""))
                            + encode_field_string(6, item.get("error_message", ""))
                            + encode_field_varint(8, item.get("status_enum", 0))
                        )
                        out += encode_field_bytes(2, entry)
                    self._send_grpc(_frame_response(out))
                elif method == "BackupGetAll":
                    out = b""
                    for task in parent.backups:
                        bmsg = (
                            encode_field_string(1, task["source_path"])
                            + encode_field_bool(6, task.get("is_enabled", True))
                            + encode_field_bool(7, task.get("watch", False))
                        )
                        smsg = (
                            encode_field_bytes(1, bmsg)
                            + encode_field_varint(2, task.get("status", 0))
                            + encode_field_string(3, task.get("status_message", ""))
                            + encode_field_varint(4, task.get("watcher_status", 0))
                            + encode_field_string(5, task.get("watcher_message", ""))
                        )
                        for err_ts, err_msg in task.get("errors", []):
                            ts_msg = encode_field_varint(1, err_ts)
                            t_err = encode_field_bytes(1, ts_msg) + encode_field_string(2, err_msg)
                            smsg += encode_field_bytes(7, t_err)
                        out += encode_field_bytes(1, smsg)
                    self._send_grpc(_frame_response(out))
                else:
                    self._send_grpc(_frame_response(b"", status=12, message="unimplemented"))

            def _send_grpc(self, payload: bytes):
                self.send_response(200)
                self.send_header("Content-Type", "application/grpc-web+proto")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        return f"http://127.0.0.1:{port}"

    def stop(self) -> None:
        if self.server:
            self.server.shutdown()
            self.server.server_close()


class TestNormalization(unittest.TestCase):
    def test_rename_subtypes(self):
        ev_move = normalize_file_item(
            CD2FileChangeItem(action="rename", is_dir="false", source_file="/a/b/x.mp4", destination_file="/a/c/x.mp4")
        )
        self.assertEqual(ev_move.action, "move")
        self.assertFalse(ev_move.is_dir)

        ev_rename = normalize_file_item(
            CD2FileChangeItem(action="rename", is_dir=False, source_file="/a/b/x.mp4", destination_file="/a/b/y.mp4")
        )
        self.assertEqual(ev_rename.action, "rename")

        ev_both = normalize_file_item(
            CD2FileChangeItem(action="rename", is_dir="1", source_file="/a/b/x.mp4", destination_file="/a/c/y.mp4")
        )
        self.assertEqual(ev_both.action, "move_rename")
        self.assertTrue(ev_both.is_dir)

        ev_mod = normalize_file_item(
            CD2FileChangeItem(action="modify", is_dir=False, source_file="/a/x.txt", destination_file="")
        )
        self.assertEqual(ev_mod.action, "modify")

    def test_mount_alert_detection(self):
        ok_ev = normalize_mount_item(CD2MountChangeItem(action="mount", mount_point="/mnt/cloud", status="ok", reason=""))
        self.assertFalse(ok_ev.is_alert)

        bad_ev = normalize_mount_item(CD2MountChangeItem(action="unmount", mount_point="/mnt/cloud", status="stopped", reason="network"))
        self.assertTrue(bad_ev.is_alert)


class TestFilterAndDenoise(unittest.TestCase):
    def test_pattern_matching_modes(self):
        self.assertTrue(match_pattern("/cloud/temp/a.mp4", "/cloud/temp"))
        self.assertFalse(match_pattern("/cloud/temp2/a.mp4", "/cloud/temp"))
        self.assertTrue(match_pattern("/cloud/media/movie.mkv", "*.mkv"))
        self.assertTrue(match_pattern("/cloud/.Trash/x.mp4", "re:/\\.Trash/"))
        self.assertFalse(match_pattern("/cloud/media/ok.mp4", "re:[invalid"))

        parsed = parse_pattern_lines("# comment\n/cloud/temp\n\n*.nfo\n")
        self.assertEqual(parsed, ["/cloud/temp", "*.nfo"])

    def test_dual_path_blacklist_and_whitelist(self):
        cfg = FilterConfig(exclude_patterns=["/cloud/staging"], include_patterns=["/cloud/media", "/cloud/staging"])
        # Moving from excluded staging -> included media should NOT be dropped
        ev_in = NormalizedFileEvent(action="move", source_path="/cloud/staging/a.mp4", dest_path="/cloud/media/a.mp4")
        # Renaming completely inside excluded staging SHOULD be dropped
        ev_stay = NormalizedFileEvent(action="rename", source_path="/cloud/staging/a.mp4", dest_path="/cloud/staging/b.mp4")
        passed, noise = filter_incoming_events([ev_in, ev_stay], cfg)
        self.assertEqual(len(passed), 1)
        self.assertEqual(passed[0].dest_path, "/cloud/media/a.mp4")
        self.assertEqual(noise, 1)

    def test_default_noise_filtered(self):
        cfg = FilterConfig(ignore_default_noise=True)
        events = [
            NormalizedFileEvent(action="create", dest_path="/cloud/a.zip.clfstmp"),
            NormalizedFileEvent(action="create", dest_path="/cloud/a.zip.clfstmp.progress"),
            NormalizedFileEvent(action="create", dest_path="/cloud/.keep"),
            NormalizedFileEvent(action="create", dest_path="/cloud/real.mp4"),
        ]
        passed, noise = filter_incoming_events(events, cfg)
        self.assertEqual([e.dest_path for e in passed], ["/cloud/real.mp4"])
        self.assertEqual(noise, 3)

    def test_duplicate_rename_flap_suppression(self):
        cfg = FilterConfig(suppress_duplicate_rename=True)
        events = [
            NormalizedFileEvent(action="rename", source_path="/cloud/dir/A.mp4", dest_path="/cloud/dir/A(1).mp4"),
            NormalizedFileEvent(action="rename", source_path="/cloud/dir/A(1).mp4", dest_path="/cloud/dir/A.mp4"),
            NormalizedFileEvent(action="rename", source_path="/cloud/dir/A.mp4", dest_path="/cloud/dir/A(1).mp4"),
            NormalizedFileEvent(action="rename", source_path="/cloud/dir/B.mp4", dest_path="/cloud/dir/B_new.mp4"),
        ]
        kept, stats = denoise_batch(events, cfg)
        self.assertEqual(len(kept), 1)
        self.assertEqual(kept[0].dest_path, "/cloud/dir/B_new.mp4")
        self.assertEqual(stats.suppressed_duplicate_rename, 3)

    def test_transient_create_delete_cancellation(self):
        cfg = FilterConfig(cancel_transient_create_delete=True)
        events = [
            NormalizedFileEvent(action="create", dest_path="/cloud/tmp/x.bin"),
            NormalizedFileEvent(action="delete", source_path="/cloud/tmp/x.bin"),
            NormalizedFileEvent(action="create", dest_path="/cloud/tmp/keep.bin"),
        ]
        kept, stats = denoise_batch(events, cfg)
        self.assertEqual([e.dest_path for e in kept], ["/cloud/tmp/keep.bin"])
        self.assertEqual(stats.suppressed_transient, 2)

        # Create -> move -> delete on original path should NOT cancel
        events2 = [
            NormalizedFileEvent(action="create", dest_path="/cloud/tmp/y.bin"),
            NormalizedFileEvent(action="move", source_path="/cloud/tmp/y.bin", dest_path="/cloud/done/y.bin"),
            NormalizedFileEvent(action="delete", source_path="/cloud/tmp/y.bin"),
        ]
        kept2, stats2 = denoise_batch(events2, cfg)
        self.assertEqual(stats2.suppressed_transient, 0)
        self.assertEqual(len(kept2), 3)

    def test_action_switches_applied_after_denoise(self):
        cfg = FilterConfig(notify_create=False, notify_delete=True)
        # Transient pair cancels out even though create notifications are disabled
        events = [
            NormalizedFileEvent(action="create", dest_path="/cloud/x.txt"),
            NormalizedFileEvent(action="delete", source_path="/cloud/x.txt"),
        ]
        kept, stats = denoise_batch(events, cfg)
        self.assertEqual(kept, [])
        self.assertEqual(stats.suppressed_transient, 2)


class TestAggregator(unittest.TestCase):
    def test_max_items_immediate_flush(self):
        flushed = []
        agg = FileEventAggregator(on_flush=flushed.append, wait_seconds=10, max_wait_seconds=60, max_items=2)
        ev = NormalizedFileEvent(action="create", dest_path="/cloud/a.mp4", event_time="2026-12-19 10:00:00")
        agg.add([ev])
        self.assertEqual(agg.pending_count(), 1)
        agg.add([ev])
        self.assertEqual(len(flushed), 1)
        self.assertEqual(len(flushed[0].events), 2)
        agg.flush_now()

    def test_update_policy_preserves_pending(self):
        flushed = []
        agg = FileEventAggregator(on_flush=flushed.append, wait_seconds=10, max_wait_seconds=60, max_items=10)
        ev = NormalizedFileEvent(action="create", dest_path="/cloud/a.mp4", event_time="2026-12-19 10:00:00")
        agg.add([ev])
        agg.update_policy(wait_seconds=20, max_wait_seconds=120, max_items=5)
        self.assertEqual(agg.pending_count(), 1)
        agg.flush_now()
        self.assertEqual(len(flushed), 1)

    def test_idle_and_flush_now(self):
        flushed = []
        agg = FileEventAggregator(on_flush=flushed.append, wait_seconds=1, max_wait_seconds=5, max_items=10)
        ev = NormalizedFileEvent(action="create", dest_path="/cloud/a.mp4", event_time="2026-12-19 10:00:00")
        agg.add([ev])
        time.sleep(1.3)
        self.assertEqual(len(flushed), 1)


class TestGrpcWebAndMonitor(unittest.TestCase):
    def test_frame_and_error_handling(self):
        framed = frame_grpc_web_request(encode_field_string(1, "hello"))
        self.assertEqual(framed[0], 0)
        resp_ok = _frame_response(encode_field_string(1, "world"), status=0)
        decoded = decode_fields(parse_grpc_web_response(resp_ok))
        self.assertEqual(decoded[1][0][1], b"world")

        resp_err = _frame_response(b"", status=16, message="permission%20denied")
        with self.assertRaises(CD2GrpcError) as ctx:
            parse_grpc_web_response(resp_err)
        self.assertEqual(ctx.exception.code, 16)
        self.assertIn("permission denied", ctx.exception.message)

    def test_mock_server_end_to_end_and_monitor_state_machine(self):
        mock = _MockCD2Server()
        base_url = mock.start()
        try:
            client = CD2GrpcWebClient(base_url=base_url, api_token="test-agent-token")
            info = client.get_runtime_info()
            self.assertEqual(info.product_name, "CloudDrive2")
            self.assertEqual(info.product_version, "1.2.4")

            # Add then update webhook.toml with readback validation
            toml1 = render_webhook_toml("http://192.168.1.100:3000", "secret123")
            ok1, msg1, info1 = client.sync_webhook_config("webhook.toml", toml1)
            self.assertTrue(ok1, msg1)
            self.assertIn("新增", msg1)
            self.assertIsNotNone(info1)
            self.assertTrue(info1.is_valid)

            toml2 = render_webhook_toml("http://192.168.1.100:3000", "secret456", enable_file_watcher=False)
            ok2, msg2, _ = client.sync_webhook_config("webhook.toml", toml2)
            self.assertTrue(ok2, msg2)
            self.assertIn("更新", msg2)

            # Configure mounts, multi-page uploads (with Error=9 & FatalError=10), and backup error
            mock.mounts = [
                {"mount_point": "/mnt/cloud1", "source_dir": "/cloud1", "auto_mount": True, "is_mounted": True},
                {"mount_point": "/mnt/cloud2", "source_dir": "/cloud2", "auto_mount": True, "is_mounted": False, "fail_reason": "token expired"},
            ]
            mock.upload_pages = [
                [{"key": "u1", "dest_path": "/cloud/ok.mp4", "status": "Finish", "status_enum": 5}],
                [{"key": "u2", "dest_path": "/cloud/bad.mp4", "status": "FatalError", "error_message": "quota exceeded", "status_enum": 10}],
            ]
            mock.backups = [
                {
                    "source_path": "/local/src",
                    "is_enabled": True,
                    "status": 2,
                    "status_message": "disk error",
                    "watcher_status": 2,
                    "watcher_message": "inotify limit",
                    "errors": [(1700000000, "upload failed")],
                }
            ]

            mon = CD2HealthMonitor(
                client,
                MonitorConfig(
                    check_connectivity=True,
                    check_mounts=True,
                    check_uploads=True,
                    check_backups=True,
                    alert_cooldown_minutes=60,
                    connectivity_fail_threshold=2,
                    upload_page_size=1,
                    max_upload_pages=5,
                ),
            )
            r1 = mon.run(prev_state={}, now_ts=1000.0)
            self.assertTrue(r1.online)
            self.assertEqual(r1.mount_online, 1)
            self.assertEqual(len(r1.mount_offline), 1)
            self.assertEqual(r1.upload_error_count, 1)
            self.assertEqual(r1.backup_error_count, 1)
            self.assertTrue(r1.backup_issues[0]["detail"].find("upload failed") >= 0)
            self.assertEqual(len(r1.new_alerts), 3)

            # Second run within cooldown -> silent
            r2 = mon.run(prev_state=r1.updated_state, now_ts=1500.0)
            self.assertEqual(len(r2.new_alerts), 0)
            self.assertEqual(len(r2.recoveries), 0)

            # Third run after cooldown -> repeat alert
            r3 = mon.run(prev_state=r2.updated_state, now_ts=5000.0)
            self.assertEqual(len(r3.new_alerts), 3)

            # Recover mount and backup
            mock.mounts[1]["is_mounted"] = True
            mock.backups[0]["status"] = 0
            mock.backups[0]["watcher_status"] = 1
            mock.backups[0]["errors"] = []
            r4 = mon.run(prev_state=r3.updated_state, now_ts=5200.0)
            self.assertEqual(len(r4.recoveries), 2)

            # Connectivity threshold: 1st fail silent, 2nd fail alerts, next ok recovers
            mock.fail_runtime = True
            f1 = mon.run(prev_state=r4.updated_state, now_ts=5300.0)
            self.assertFalse(f1.online)
            self.assertEqual(len(f1.new_alerts), 0)
            f2 = mon.run(prev_state=f1.updated_state, now_ts=5400.0)
            self.assertEqual(len(f2.new_alerts), 1)
            self.assertEqual(f2.new_alerts[0]["kind"], "connectivity")

            mock.fail_runtime = False
            rec = mon.run(prev_state=f2.updated_state, now_ts=5500.0)
            self.assertTrue(rec.online)
            self.assertTrue(any(x["kind"] == "connectivity" for x in rec.recoveries))
        finally:
            mock.stop()


class TestPluginIntegration(unittest.TestCase):
    def _make_plugin(self, **overrides):
        plugin = CloudDrive2Notify()
        sent = []
        plugin._store = {}

        def _capture(**kwargs):
            sent.append(kwargs)
            return True

        plugin.post_message = _capture
        cfg = {
            "enabled": True,
            "notify": True,
            "aggregate_notify": False,
            "notify_channel": "Wechat",
            "notify_mtype": "Manual",
            "alert_notify_channel": "Feishu",
            "alert_notify_mtype": "Plugin",
            "show_file_name": True,
            "detail_limit": 5,
            **overrides,
        }
        plugin.init_plugin(cfg)
        return plugin, sent

    def test_auth_and_routes(self):
        plugin, sent = self._make_plugin(webhook_secret="custom-secret")
        apis = plugin.get_api()
        self.assertEqual({a["path"] for a in apis}, {"/file_notify", "/mount_notify"})

        req = CD2FileNotifyRequest(
            device_name="NAS-DEMO",
            event_time="2026-12-19 10:00:00",
            data=[CD2FileChangeItem(action="create", is_dir=False, destination_file="/cloud/movies/demo.mkv")],
        )
        bad = plugin.file_notify(apikey="wrong", request=req)
        self.assertFalse(bad.success)
        self.assertEqual(len(sent), 0)

        ok = plugin.file_notify(apikey="custom-secret", request=req)
        self.assertTrue(ok.success)
        self.assertEqual(len(sent), 1)
        self.assertNotIn("*", sent[0]["text"])
        self.assertNotIn("#", sent[0]["text"])
        self.assertIsNotNone(sent[0].get("rich_content"))
        self.assertEqual(sent[0]["channel"].name, "Wechat")

    def test_fallback_to_mp_api_token_and_empty_denied(self):
        plugin, sent = self._make_plugin(webhook_secret="")
        req = CD2FileNotifyRequest(
            event_time="2026-12-19 10:00:00",
            data=[CD2FileChangeItem(action="create", is_dir=False, destination_file="/cloud/a.mkv")],
        )
        self.assertFalse(plugin.file_notify(apikey="", request=req).success)
        self.assertTrue(plugin.file_notify(apikey="mp-system-token-test", request=req).success)
        self.assertEqual(len(sent), 1)

    def test_privacy_mode_hides_paths_in_notify_but_keeps_history(self):
        plugin, sent = self._make_plugin(show_file_name=False)
        req = CD2FileNotifyRequest(
            event_time="2026-12-19 10:05:00",
            data=[CD2FileChangeItem(action="delete", is_dir=False, source_file="/cloud/private/secret.mkv")],
        )
        res = plugin.file_notify(apikey="mp-system-token-test", request=req)
        self.assertTrue(res.success)
        self.assertNotIn("secret.mkv", sent[0]["text"])
        hist = plugin.get_data("history")
        self.assertIn("secret.mkv", hist[0]["details"][0])

    def test_mount_alert_uses_alert_channel(self):
        plugin, sent = self._make_plugin()
        req = CD2MountNotifyRequest(
            device_name="NAS-DEMO",
            event_time="2026-12-19 10:10:00",
            data=[CD2MountChangeItem(action="unmount", mount_point="/mnt/cloud", status="error", reason="auth fail")],
        )
        res = plugin.mount_notify(apikey="mp-system-token-test", request=req)
        self.assertTrue(res.success)
        self.assertEqual(sent[0]["channel"].name, "Feishu")
        self.assertEqual(sent[0]["mtype"].name, "Plugin")

    def test_form_and_page_schemas(self):
        plugin, _ = self._make_plugin()
        form, defaults = plugin.get_form()
        self.assertIsInstance(form, list)
        self.assertTrue(len(form) > 0)
        self.assertIn("_toml_preview", defaults)
        self.assertIn("YOUR_API_TOKEN", defaults["_toml_preview"])

        # Seed one record and verify get_page() builds expansion panels
        req = CD2FileNotifyRequest(
            event_time="2026-12-19 10:20:00",
            data=[CD2FileChangeItem(action="create", is_dir=False, destination_file="/cloud/movies/a.mp4")],
        )
        plugin.file_notify(apikey="mp-system-token-test", request=req)
        page = plugin.get_page()
        self.assertIsInstance(page, list)
        self.assertTrue(any(el.get("component") == "VExpansionPanels" for el in page))

    def test_v101_error_humanizer_and_concise_formatting(self):
        rust_err = (
            'backup_to: create dest path "/cloudopen/media/Show/Season 1" failed: '
            'CloudApiError(CloudApiError { api_name: "cloudopen", api_user: "999999", '
            'code: "770004", message: "已达到当前访问上限，请稍后再试" })'
        )
        clean_rust = humanize_cd2_error(rust_err)
        self.assertEqual(clean_rust, "cloudopen (770004) 已达到当前访问上限，请稍后再试")
        self.assertNotIn("999999", clean_rust)
        self.assertNotIn("CloudApiError", clean_rust)

        text_err = "api error Cloud cloudopen(999999) api error: code: 770004, message: 已达到当前访问上限，请稍后再试"
        clean_text = humanize_cd2_error(text_err)
        self.assertEqual(clean_text, "cloudopen (770004) 已达到当前访问上限，请稍后再试")
        self.assertNotIn("999999", clean_text)

        short = short_display_name("/cloudopen/media/Show/VeryLongSeriesName - S01E09 - 2160p.WEB-DL.H265.DDP5.1-GROUP.mkv", max_len=40)
        self.assertLessEqual(len(short), 40)
        self.assertTrue(short.endswith(".mkv"))
        self.assertIn("…", short)

        alerts = [
            {
                "kind": "upload",
                "target": "Show - S01E09.mkv",
                "full_path": "/cloudopen/media/Show/Show - S01E09.mkv",
                "reason": clean_text,
                "occurred_at": "",
            },
            {
                "kind": "upload",
                "target": "Show - S01E10.mkv",
                "full_path": "/cloudopen/media/Show/Show - S01E10.mkv",
                "reason": clean_text,
                "occurred_at": "",
            },
            {
                "kind": "backup",
                "target": "Staging",
                "full_path": "/local/Staging",
                "reason": clean_rust,
                "occurred_at": "12-18 19:50",
            },
        ]
        title, text, blocks, hist_lines = _format_health_alerts(alerts, "2026-12-19 20:05:00")
        self.assertEqual(title, "【CloudDrive2 告警】发现 3 项异常")
        self.assertNotIn("[upload]", text)
        self.assertNotIn("[backup]", text)
        self.assertIn("上传失败（2 项）", text)
        self.assertEqual(text.count("Show - S01E09.mkv"), 1)
        self.assertEqual(text.count("770004"), 2)  # once for grouped uploads, once for backup
        self.assertIn("12-18 19:50", text)
        self.assertNotIn("*", text)
        self.assertNotIn("#", text)
        self.assertTrue(len(blocks) >= 2)
        self.assertTrue(any("/cloudopen/media/Show/Show - S01E09.mkv" in h for h in hist_lines))

    def test_v101_uniform_file_batch_drops_redundant_labels(self):
        plugin, sent = self._make_plugin()
        req = CD2FileNotifyRequest(
            event_time="2026-12-19 20:10:00",
            data=[
                CD2FileChangeItem(action="create", is_dir=False, destination_file="/cloud/show/E01.mkv"),
                CD2FileChangeItem(action="create", is_dir=False, destination_file="/cloud/show/E02.mkv"),
            ],
        )
        plugin.file_notify(apikey="mp-system-token-test", request=req)
        self.assertEqual(len(sent), 1)
        body = sent[0]["text"]
        self.assertNotIn("变动汇总：", body)
        self.assertNotIn("[新增文件]", body)
        self.assertIn("目录：/cloud/show", body)
        self.assertIn("• E01.mkv", body)
        self.assertIn("• E02.mkv", body)

    def test_v101_backup_error_watermark_prevents_zombie_alerts(self):
        mock = _MockCD2Server()
        base_url = mock.start()
        try:
            client = CD2GrpcWebClient(base_url=base_url, api_token="test-agent-token")
            mon = CD2HealthMonitor(
                client,
                MonitorConfig(check_connectivity=True, check_mounts=False, check_uploads=False, check_backups=True),
            )
            # Stale (>1h old) error on an otherwise Idle/Watching task -> baseline watermark only, zero alerts
            mock.backups = [
                {
                    "source_path": "/local/staging",
                    "is_enabled": True,
                    "status": 0,
                    "watcher_status": 1,
                    "errors": [(1000, "old error")],
                }
            ]
            r1 = mon.run(prev_state={}, now_ts=10000.0)
            self.assertEqual(len(r1.new_alerts), 0)
            self.assertEqual(r1.updated_state["backup_error_watermarks"]["/local/staging"], 1000)

            # New error arrives -> triggers exactly once, then stays silent even past cooldown
            mock.backups[0]["errors"].append((10100, "fresh error"))
            r2 = mon.run(prev_state=r1.updated_state, now_ts=10200.0)
            self.assertEqual(len(r2.new_alerts), 1)
            self.assertEqual(r2.new_alerts[0]["reason"], "fresh error")
            self.assertEqual(r2.updated_state["active_alerts"], {})

            r3 = mon.run(prev_state=r2.updated_state, now_ts=20000.0)
            self.assertEqual(len(r3.new_alerts), 0)
            self.assertEqual(len(r3.recoveries), 0)

            # Legacy v1.0.0 idle backup zombie fingerprint cleared silently without false recovery
            legacy_state = dict(r3.updated_state)
            legacy_state["active_alerts"] = {
                "backup:/local/staging:0:1:1000": {
                    "kind": "backup",
                    "title": "备份异常：/local/staging",
                    "notify_recovery": True,
                    "last_alerted_at": 1000.0,
                }
            }
            r4 = mon.run(prev_state=legacy_state, now_ts=21000.0)
            self.assertEqual(r4.updated_state["active_alerts"], {})
            self.assertEqual(len(r4.recoveries), 0)
        finally:
            mock.stop()


if __name__ == "__main__":
    unittest.main()
