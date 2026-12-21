"""Comprehensive unit & safety-invariant tests for CloudAdultStrm."""
from __future__ import annotations

import os
import sys
import tempfile
import types
import unittest
from pathlib import Path

# Provide minimal MoviePilot v3 SDK stubs when running unit tests outside the MP container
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
    app_m = types.ModuleType("app")
    schemas_m = types.ModuleType("app.schemas")
    types_m = types.ModuleType("app.schemas.types")
    from enum import Enum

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
            return Path(tempfile.gettempdir()) / "cas_test_data"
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
        def info(self, msg): pass
        def warning(self, msg): pass
        def error(self, msg): pass
    sdk_log.logger = _Logger()
    app_m.schemas = schemas_m
    sys.modules["app"] = app_m
    sys.modules["app.schemas"] = schemas_m
    sys.modules["app.schemas.types"] = types_m
    sys.modules["app.plugins"] = plugins_m
    sys.modules["app.sdk"] = sdk_m
    sys.modules["app.sdk.events"] = sdk_ev
    sys.modules["app.sdk.logging"] = sdk_log

ROOT = Path(__file__).resolve().parents[1] / "plugins.v2"
sys.path.insert(0, str(ROOT))

from cloudadultstrm import CloudAdultStrm

from cloudadultstrm.deleter import SafeCloudDeleter
from cloudadultstrm.inode_index import InodeIndex, parse_cloud_path_from_strm
from cloudadultstrm.inspector import HealthInspector
from cloudadultstrm.models import ZoneRule, parse_zone_rules
from cloudadultstrm.organizer import CloudOrganizer
from cloudadultstrm.sanitizer import (
    clean_code_filename,
    clean_en_filename,
    clean_free_cn_filename,
    is_junk_file,
    parse_code,
)
from cloudadultstrm.webdav import WebDAVClient, WebDAVError


class FakeDAV(WebDAVClient):
    """In-memory WebDAV simulator enforcing real safety checks."""

    def __init__(self, tree: dict):
        super().__init__("http://127.0.0.1:19798/dav", retries=1, sleep_sec=0)
        # tree maps normalized path -> {"is_dir": bool, "size": int}
        self.tree = {k.rstrip("/"): v for k, v in tree.items()}
        self.moved = []
        self.deleted = []

    def propfind(self, path: str, depth: str = "1"):
        norm = path.rstrip("/")
        if norm not in self.tree:
            return []
        rows = [{"path": norm, "name": norm.rsplit("/", 1)[-1], **self.tree[norm]}]
        if depth == "0":
            return rows
        prefix = norm + "/"
        for p, meta in list(self.tree.items()):
            if p.startswith(prefix) and "/" not in p[len(prefix):]:
                rows.append({"path": p, "name": p.rsplit("/", 1)[-1], **meta})
        return rows

    def mkcol(self, path: str, stop_roots=None):
        norm = path.rstrip("/")
        self.tree.setdefault(norm, {"is_dir": True, "size": 0})

    def move_file(self, src: str, dest: str, dry_run: bool = False) -> bool:
        self.moved.append((src, dest, dry_run))
        if not dry_run:
            self.tree[dest.rstrip("/")] = self.tree.pop(src.rstrip("/"))
        return True

    def request(self, method: str, path: str, data=None, headers=None):
        if method == "DELETE":
            norm = path.rstrip("/")
            self.deleted.append((norm, False))
            self.tree.pop(norm, None)
            return 204, b""
        raise NotImplementedError(f"FakeDAV.request does not implement {method}")

    def delete_file(self, path: str, dry_run: bool = False) -> bool:
        info = self.stat(path)
        if info is None:
            return False
        if info.get("is_dir"):
            raise WebDAVError(f"SAFETY REFUSAL: attempted directory DELETE on {path}")
        self.deleted.append((path, dry_run))
        if not dry_run:
            self.tree.pop(path.rstrip("/"), None)
        return True


class TestCloudAdultStrm(unittest.TestCase):
    def test_zone_rule_parsing_and_mapping(self):
        raw = """
        # comment line
        /115open/云下载/adult/JP|/115open/media/adult/inbox/JP|/data/in/JP|/data/lib/JP|/115media/adult/JP|JP
        /115open/云下载/adult/EN|/115open/media/adult/inbox/EN|/data/in/EN|/data/lib/EN||en
        """
        rules = parse_zone_rules(raw)
        self.assertEqual(len(rules), 2)
        self.assertEqual(rules[0].region, "JP")
        self.assertEqual(
            rules[0].map_media_server_path("/115media/adult/JP/ACHJ/ACHJ-094/ACHJ-094.strm"),
            "/data/lib/JP/ACHJ/ACHJ-094/ACHJ-094.strm",
        )
        self.assertIsNone(rules[0].map_media_server_path("/115media/影视/Movie/test.strm"))
        self.assertEqual(rules[1].media_server_prefix, "/data/lib/EN")

    def test_sanitizer_jp_en_cn(self):
        self.assertEqual(parse_code("abc.com@SSIS-724-LTX.mkv", "JP"), "SSIS-724")
        self.assertEqual(clean_code_filename("abc.com@SSIS-724-LTX.mkv", "SSIS-724"), "SSIS-724-LTX.mkv")
        self.assertEqual(parse_code("300MIUM-1234-C.mp4", "JP"), "300MIUM-1234")
        self.assertEqual(clean_code_filename("MIZD-393-cd2.mp4", "MIZD-393"), "MIZD-393-cd2.mp4")
        self.assertEqual(parse_code("91CM-226.ts**..ts", "CN"), "91CM-226")
        self.assertEqual(clean_code_filename("91CM-226.ts**..ts", "91CM-226"), "91CM-226.ts")
        self.assertEqual(parse_code("XB2826.mp4", "CN"), "XB-2826")
        # EN must NEVER match JP code regex
        self.assertIsNone(parse_code("EvilAngel.26.09.18.Scene-02.mp4", "EN"))
        self.assertEqual(
            clean_en_filename("EvilAngel.26.09.18.My.Fantasy.With.Rocco.Scene-02-中字.mp4"),
            "EvilAngel.26.09.18.My.Fantasy.With.Rocco.Scene-02-C.mp4",
        )
        self.assertEqual(
            clean_en_filename("EroticaX.19.11.20.C.J.Miles.mp4"),
            "EroticaX.19.11.20.C.J.Miles.mp4",
        )
        self.assertIsNone(clean_en_filename("[站点] 纯中文无英文.mp4"))
        self.assertEqual(clean_free_cn_filename("【水冰月】JK嫩模**..mp4"), "JK嫩模.mp4")
        self.assertTrue(is_junk_file("最新地址.html", ".html", 1024, None, "JP"))
        self.assertFalse(is_junk_file("ShortClip.mp4", ".mp4", 10 * 1024 * 1024, None, "EN"))

    def test_strm_cloud_path_parser(self):
        one = "http://192.168.1.100:18003/?pickcode=abc123&sha1=AD770DD21205BD754DDD6D85F398C44B5228BFD6/media/adult/inbox/JP/ACHJ-094-LTX.mp4"
        self.assertEqual(
            parse_cloud_path_from_strm(one, "/115open/media/adult/inbox/JP"),
            "/115open/media/adult/inbox/JP/ACHJ-094-LTX.mp4",
        )
        # Containment check: outside cloud_inbox MUST return None
        outside = "http://192.168.1.100:18003/?pickcode=abc&sha1=ABCD1234/media/影视/Movie/foo.mp4"
        self.assertIsNone(parse_cloud_path_from_strm(outside, "/115open/media/adult/inbox/JP"))

    def test_webdav_refuses_directory_delete(self):
        dav = FakeDAV({"/115open/media/adult/inbox/JP": {"is_dir": True, "size": 0}})
        with self.assertRaises(WebDAVError):
            dav.delete_file("/115open/media/adult/inbox/JP", dry_run=False)

    def test_organizer_never_deletes_dirs_and_quarantines_dirty_en(self):
        dav = FakeDAV(
            {
                "/115open/云下载/adult/EN": {"is_dir": True, "size": 0},
                "/115open/云下载/adult/EN/pack1": {"is_dir": True, "size": 0},
                "/115open/云下载/adult/EN/pack1/广告.html": {"is_dir": False, "size": 100},
                "/115open/云下载/adult/EN/pack1/Blacked.26.11.19.Frances.Bentley-中字.mp4": {"is_dir": False, "size": 500_000_000},
                "/115open/云下载/adult/EN/pack1/纯中文没有英文.mp4": {"is_dir": False, "size": 500_000_000},
                "/115open/media/adult/inbox/EN": {"is_dir": True, "size": 0},
            }
        )
        rule = ZoneRule(
            "/115open/云下载/adult/EN",
            "/115open/media/adult/inbox/EN",
            "/tmp/in",
            "/tmp/lib",
            "/115media/EN",
            "EN",
        )
        org = CloudOrganizer(dav)
        stats = org.run_zone(rule, dry_run=False)
        self.assertEqual(stats.moved, 1)
        self.assertEqual(stats.deleted, 1)
        self.assertEqual(stats.quarantined, 1)
        # Directory MUST still exist
        self.assertIn("/115open/云下载/adult/EN/pack1", dav.tree)
        self.assertIn("/115open/media/adult/inbox/EN/Blacked.26.11.19.Frances.Bentley-C.mp4", dav.tree)

    def test_deleter_four_safety_guards_and_inspector(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            in_dir = root / "in" / "JP"
            lib_dir = root / "lib" / "JP"
            in_dir.mkdir(parents=True)
            lib_dir.mkdir(parents=True)

            # Create 2 movies hardlinked from inbox to library
            f1_in = in_dir / "ACHJ-094-LTX.strm"
            f1_in.write_text(
                "http://192.168.1.100:18003/?pickcode=abc&sha1=DEADBEEF/media/adult/inbox/JP/ACHJ-094-LTX.mp4",
                encoding="utf-8",
            )
            f1_lib_dir = lib_dir / "ACHJ" / "ACHJ-094 爱弓凉 2026"
            f1_lib_dir.mkdir(parents=True)
            f1_lib = f1_lib_dir / "ACHJ-094-LTX破解.strm"
            os.link(f1_in, f1_lib)
            f1_lib.with_suffix(".nfo").write_text("<movie><title>ACHJ-094</title></movie>", encoding="utf-8")
            (f1_lib_dir / "poster.jpg").write_bytes(b"x" * 1000)

            f2_in = in_dir / "IPX-776-UC.strm"
            f2_in.write_text(
                "http://192.168.1.100:18003/?pickcode=def&sha1=CAFEBABE/media/adult/inbox/JP/IPX-776-UC.mp4",
                encoding="utf-8",
            )
            f2_lib_dir = lib_dir / "IPX" / "IPX-776 田中柠檬 2021"
            f2_lib_dir.mkdir(parents=True)
            f2_lib = f2_lib_dir / "IPX-776-UC.strm"
            os.link(f2_in, f2_lib)

            rule = ZoneRule(
                "/115open/云下载/adult/JP",
                "/115open/media/adult/inbox/JP",
                str(in_dir),
                str(lib_dir),
                "/115media/adult/JP",
                "JP",
            )
            idx = InodeIndex(root / "idx.db")
            inspector = HealthInspector(idx)
            report = inspector.inspect([rule], refresh_index=True)
            self.assertEqual(report["indexed_links"], 2)
            self.assertEqual(report["zones"][0]["inbox_unlinked"], 0)
            self.assertEqual(report["zones"][0]["missing_nfo"], 1)  # f2 lacks nfo

            dav = FakeDAV(
                {
                    "/115open/media/adult/inbox/JP": {"is_dir": True, "size": 0},
                    "/115open/media/adult/inbox/JP/ACHJ-094-LTX.mp4": {"is_dir": False, "size": 5_000_000_000},
                    "/115open/media/adult/inbox/JP/IPX-776-UC.mp4": {"is_dir": False, "size": 5_000_000_000},
                }
            )
            deleter = SafeCloudDeleter(
                rules=[rule],
                index=idx,
                dav=dav,
                dry_run=False,
                cooldown_seconds=0,
                wash_guard_seconds=300,
                breaker_window_seconds=60,
                breaker_max_events=1,
            )

            # Guard A: Wash sibling present -> MUST SKIP (and MUST NOT consume breaker quota)
            f2_lib.unlink()
            (f2_lib_dir / "IPX-776-LTX破解.strm").write_text("new", encoding="utf-8")
            r_wash = deleter.handle_delete_event("/115media/adult/JP/IPX/IPX-776 田中柠檬 2021/IPX-776-UC.strm", async_run=False)
            self.assertEqual(r_wash["status"], "SKIP_WASH_SIBLING")
            self.assertTrue(f2_in.exists())

            # Guard B: Real Emby delete -> deletes 115 single file & inbox .strm
            f1_lib.unlink()
            r_ok = deleter.handle_delete_event("/115media/adult/JP/ACHJ/ACHJ-094 爱弓凉 2026/ACHJ-094-LTX破解.strm", async_run=False)
            self.assertEqual(r_ok["status"], "DELETE_OK")
            self.assertFalse(f1_in.exists())
            self.assertNotIn("/115open/media/adult/inbox/JP/ACHJ-094-LTX.mp4", dav.tree)

            # Guard C: 2nd real delete inside window (breaker_max_events=1) -> CIRCUIT_BREAKER
            r_brk = deleter.handle_delete_event("/115media/adult/JP/OTHER/X-001/X-001.strm", async_run=False)
            self.assertEqual(r_brk["status"], "CIRCUIT_BREAKER")

    def test_plugin_lifecycle_form_page_services(self):
        plugin = CloudAdultStrm()
        form, defaults = plugin.get_form()
        self.assertIsInstance(form, list)
        self.assertIn("zone_rules", defaults)
        self.assertTrue(defaults["organize_dry_run"])
        self.assertTrue(defaults["delete_dry_run"])

        plugin.init_plugin({
            **defaults,
            "enabled": True,
            "organize_enabled": True,
            "inspect_enabled": True,
            "delete_enabled": True,
            "zone_rules": "/115open/in|/115open/box|/tmp/in|/tmp/lib|/115media/JP|JP",
        })
        self.assertTrue(plugin.get_state())
        svcs = plugin.get_service()
        self.assertEqual(len(svcs), 2)
        page = plugin.get_page()
        self.assertIsInstance(page, list)

    def test_structured_root_config_builds_zones(self):
        from cloudadultstrm.models import build_zone_rules_from_config
        rules = build_zone_rules_from_config({
            "zones": ["JP", "EN", "CN"],
            "custom_zones": "VR",
            "cloud_staging_root": "/115open/云下载/adult",
            "cloud_inbox_root": "/115open/media/adult/inbox",
            "local_inbox_root": "/strm/adult/inbox",
            "local_library_root": "/strm/adult",
            "media_server_root": "/115media/adult",
        })
        self.assertEqual(len(rules), 4)
        self.assertEqual(rules[0].cloud_staging, "/115open/云下载/adult/JP")
        self.assertEqual(rules[0].media_server_prefix, "/115media/adult/JP")
        self.assertEqual(rules[0].region, "JP")
        self.assertEqual(rules[3].region, "GENERIC")
        self.assertEqual(
            rules[1].map_media_server_path("/115media/adult/EN/Blacked/a.strm"),
            "/strm/adult/EN/Blacked/a.strm",
        )

    def test_ad_presets_and_large_video_shield(self):
        from cloudadultstrm.sanitizer import DEFAULT_EXTRA_JUNK_KEYWORDS
        extras = [k.strip() for k in DEFAULT_EXTRA_JUNK_KEYWORDS.split(",") if k.strip()]
        # Small ad clips MUST be flagged as junk
        self.assertTrue(is_junk_file("台湾uu美少女直播 20年信誉保证服务全球.mp4", ".mp4", 15_000_000, None, "JP", 40, extras))
        self.assertTrue(is_junk_file("澳门葡京裸聊宣传片.mp4", ".mp4", 25_000_000, None, "JP", 40, extras))
        self.assertTrue(is_junk_file("最 新 位 址 獲 取.mht", ".mht", 12_000, None, "JP", 40, extras))
        # Large full-length movie (>= 200MB) MUST NEVER be deleted even if title contains ad words
        self.assertFalse(is_junk_file("SSIS-123 澳门美女直播间.mp4", ".mp4", 3_500_000_000, "SSIS-123", "JP", 40, extras))

    def test_ltx_version_classification_and_full_lifecycle(self):
        from cloudadultstrm.ltx_upgrader import (
            DEFAULT_LTX_ALREADY_KEYWORDS,
            DEFAULT_OLD_CRACK_KEYWORDS,
            LtxUpgrader,
            LtxUpgradeStore,
            classify_movie_version,
            parse_csv_tokens,
        )

        ltx_kw = parse_csv_tokens(DEFAULT_LTX_ALREADY_KEYWORDS)
        old_kw = parse_csv_tokens(DEFAULT_OLD_CRACK_KEYWORDS)
        self.assertEqual(classify_movie_version("SSIS-123-LTX破解.strm", ltx_kw, old_kw), "ltx")
        self.assertEqual(classify_movie_version("IPX-100-U.strm", ltx_kw, old_kw), "old_crack")
        self.assertEqual(classify_movie_version("IPX-101-UC.strm", ltx_kw, old_kw), "old_crack")
        self.assertEqual(classify_movie_version("IPX-102-无码破解.strm", ltx_kw, old_kw), "old_crack")
        self.assertEqual(classify_movie_version("JUR-200-C.strm", ltx_kw, old_kw), "censored")
        # Letter U inside code prefix MUST NOT falsely trigger -U crack detection
        self.assertEqual(classify_movie_version("JUR-200.strm", ltx_kw, old_kw), "censored")

        class FakeAVdb:
            def __init__(self, articles, history):
                self._articles = articles
                self._history = set(history)
                self.submitted = []

            def list_ltx_articles(self):
                return self._articles

            def list_ltx_downloaded_numbers(self):
                return set(self._history)

            def submit_download(self, tid, downloader, save_path):
                self.submitted.append((tid, downloader, save_path))
                return {"ok": True}

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            in_dir = root / "in" / "JP"
            lib_dir = root / "lib" / "JP"
            in_dir.mkdir(parents=True)
            lib_dir.mkdir(parents=True)

            # 1) JUR-200: censored movie (hardlinked from inbox)
            in_jur = in_dir / "JUR-200-C.strm"
            in_jur.write_text("http://192.168.1.100:18003/?pickcode=a&sha1=AAAA/media/adult/inbox/JP/JUR-200-C.mp4", encoding="utf-8")
            lib_jur_dir = lib_dir / "JUR" / "JUR-200 女优 2025"
            lib_jur_dir.mkdir(parents=True)
            lib_jur = lib_jur_dir / "JUR-200-C.strm"
            os.link(in_jur, lib_jur)
            lib_jur.with_suffix(".nfo").write_text("<movie><dateadded>2026-08-01 10:00:00</dateadded></movie>", encoding="utf-8")

            # 2) IPX-100: old_crack before cutoff 2026-11-03 -> should upgrade
            in_ipx = in_dir / "IPX-100-U.strm"
            in_ipx.write_text("http://192.168.1.100:18003/?pickcode=b&sha1=BBBB/media/adult/inbox/JP/IPX-100-U.mp4", encoding="utf-8")
            lib_ipx_dir = lib_dir / "IPX" / "IPX-100 女优 2024"
            lib_ipx_dir.mkdir(parents=True)
            lib_ipx = lib_ipx_dir / "IPX-100-U.strm"
            os.link(in_ipx, lib_ipx)
            lib_ipx.with_suffix(".nfo").write_text("<movie><dateadded>2026-05-01 10:00:00</dateadded></movie>", encoding="utf-8")

            # 3) IPX-200: old_crack AFTER cutoff 2026-11-03 -> must skip!
            lib_ipx2_dir = lib_dir / "IPX" / "IPX-200 女优 2026"
            lib_ipx2_dir.mkdir(parents=True)
            lib_ipx2 = lib_ipx2_dir / "IPX-200-UC.strm"
            lib_ipx2.write_text("http://192.168.1.100:18003/?pickcode=c&sha1=CCCC/media/adult/inbox/JP/IPX-200-UC.mp4", encoding="utf-8")
            lib_ipx2.with_suffix(".nfo").write_text("<movie><dateadded>2026-11-20 10:00:00</dateadded></movie>", encoding="utf-8")

            # 4) SSIS-300: already in AVdb LTX download history -> must skip!
            lib_ssis_dir = lib_dir / "SSIS" / "SSIS-300 女优 2025"
            lib_ssis_dir.mkdir(parents=True)
            (lib_ssis_dir / "SSIS-300.strm").write_text("x", encoding="utf-8")

            rule = ZoneRule(
                "/115open/云下载/adult/JP",
                "/115open/media/adult/inbox/JP",
                str(in_dir),
                str(lib_dir),
                "/115media/adult/JP",
                "JP",
            )
            idx = InodeIndex(root / "inode.db")
            idx.rebuild([rule])
            store = LtxUpgradeStore(root / "ltx.db")
            dav = FakeDAV(
                {
                    "/115open/media/adult/inbox/JP": {"is_dir": True, "size": 0},
                    "/115open/media/adult/inbox/JP/JUR-200-C.mp4": {"is_dir": False, "size": 4_000_000_000},
                    "/115open/media/adult/inbox/JP/IPX-100-U.mp4": {"is_dir": False, "size": 4_000_000_000},
                }
            )
            avdb = FakeAVdb(
                articles={
                    "JUR-200": [{"tid": 1001, "number": "JUR-200", "title": "JUR-200 LTX", "magnet": "", "size_bytes": None}],
                    "IPX-100": [{"tid": 1002, "number": "IPX-100", "title": "IPX-100 LTX", "magnet": "", "size_bytes": None}],
                    "IPX-200": [{"tid": 1003, "number": "IPX-200", "title": "IPX-200 LTX", "magnet": "", "size_bytes": None}],
                    "SSIS-300": [{"tid": 1004, "number": "SSIS-300", "title": "SSIS-300 LTX", "magnet": "", "size_bytes": None}],
                },
                history={"SSIS-300"},
            )

            # Step 1: Dry-run finds JUR-200 (censored) + IPX-100 (old_crack < cutoff), skips IPX-200 & SSIS-300, submits 0!
            up_dry = LtxUpgrader(
                rules=[rule], store=store, index=idx, avdb=avdb, dav=dav,
                dry_run=True, cutoff_date="2026-11-03", batch_limit=5,
            )
            r1 = up_dry.run()
            self.assertEqual(r1.candidates_found, 2)
            self.assertEqual(r1.dry_would_submit, 2)
            self.assertEqual(r1.skipped_post_cutoff, 1)
            self.assertEqual(r1.skipped_history, 1)
            self.assertEqual(len(avdb.submitted), 0)

            # Step 2: Live run submits JUR-200 & IPX-100 into rule.cloud_staging
            up_live = LtxUpgrader(
                rules=[rule], store=store, index=idx, avdb=avdb, dav=dav,
                dry_run=False, cutoff_date="2026-11-03", batch_limit=5,
            )
            r2 = up_live.run()
            self.assertEqual(r2.submitted, 2)
            self.assertEqual(len(avdb.submitted), 2)
            self.assertEqual(avdb.submitted[0][2], "/115open/云下载/adult/JP")
            # Old files MUST still exist because new LTX hasn't landed yet!
            self.assertTrue(lib_jur.exists())
            self.assertIn("/115open/media/adult/inbox/JP/JUR-200-C.mp4", dav.tree)

            # Step 3: New JUR-200-LTX破解.strm + valid NFO lands -> Phase A safely cleans ONLY old JUR-200!
            new_jur = lib_jur_dir / "JUR-200-LTX破解.strm"
            new_jur.write_text("http://192.168.1.100:18003/?pickcode=new&sha1=9999/media/adult/inbox/JP/JUR-200-LTX.mp4", encoding="utf-8")
            new_jur.with_suffix(".nfo").write_text("<movie><title>JUR-200 LTX</title></movie>", encoding="utf-8")

            r3 = up_live.run()
            self.assertEqual(r3.completed_replacements, 1)
            self.assertTrue(new_jur.exists())
            self.assertFalse(lib_jur.exists())
            self.assertFalse(in_jur.exists())
            self.assertNotIn("/115open/media/adult/inbox/JP/JUR-200-C.mp4", dav.tree)
            # IPX-100 new LTX hasn't landed -> old IPX-100 MUST remain untouched!
            self.assertTrue(lib_ipx.exists())
            self.assertIn("/115open/media/adult/inbox/JP/IPX-100-U.mp4", dav.tree)
            self.assertEqual(store.get("JUR-200")["status"], "COMPLETED")
            self.assertEqual(store.get("IPX-100")["status"], "SUBMITTED")

    def test_v201_auto_ltx_tagging_and_all_site_priority(self):
        from cloudadultstrm.avdb_client import AVdbClient
        # 1) Multi-number splitting & CN-sub LTX priority
        self.assertEqual(AVdbClient._split_numbers("HUNTC-701,HUNTC-00701"), ["HUNTC-701", "HUNTC-00701"])
        a_ltx = {"tid": 200, "website": "ltx", "section": "LTX破解", "title": "ABC-123 LTX"}
        a_sht_sub = {"tid": 100, "website": "sehuatang", "section": "中文字幕", "title": "ABC-123 [LTX模型破解] 中文字幕"}
        a_x1080 = {"tid": 300, "website": "x1080x", "section": "亚洲无码", "title": "ABC-123 [LTX]"}
        ordered = sorted([a_x1080, a_ltx, a_sht_sub], key=AVdbClient._article_priority, reverse=True)
        self.assertEqual(ordered[0]["website"], "sehuatang")
        self.assertEqual(ordered[1]["website"], "ltx")

        # 2) Organizer auto-tags -LTX from parent folder name OR AVdb/queue ltx_codes, without falsely tagging normal -U
        dav = FakeDAV(
            {
                "/115open/云下载/adult/JP": {"is_dir": True, "size": 0},
                "/115open/云下载/adult/JP/[LTX模型破解]JUR-897-UC": {"is_dir": True, "size": 0},
                "/115open/云下载/adult/JP/[LTX模型破解]JUR-897-UC/JUR-897-UC.mp4": {"is_dir": False, "size": 4_000_000_000},
                "/115open/云下载/adult/JP/JUR-583-U.mp4": {"is_dir": False, "size": 4_000_000_000},
                "/115open/云下载/adult/JP/SSIS-999-U.mp4": {"is_dir": False, "size": 4_000_000_000},
                "/115open/media/adult/inbox/JP": {"is_dir": True, "size": 0},
            }
        )
        rule = ZoneRule(
            "/115open/云下载/adult/JP",
            "/115open/media/adult/inbox/JP",
            "/tmp/in",
            "/tmp/lib",
            "/115media/JP",
            "JP",
        )
        org = CloudOrganizer(dav, ltx_codes={"JUR-583"}, ltx_keywords=["LTX"])
        stats = org.run_zone(rule, dry_run=False)
        self.assertEqual(stats.moved, 3)
        self.assertIn("/115open/media/adult/inbox/JP/JUR-897-LTX-UC.mp4", dav.tree)
        self.assertIn("/115open/media/adult/inbox/JP/JUR-583-LTX-U.mp4", dav.tree)
        self.assertIn("/115open/media/adult/inbox/JP/SSIS-999-U.mp4", dav.tree)

    def test_v210_event_handoff_and_legacy_cloud_cleanup(self):
        from cloudadultstrm.inode_index import derive_cloud_media_root
        from cloudadultstrm.ltx_upgrader import LtxUpgrader, LtxUpgradeStore

        # Media root derivation safety
        self.assertEqual(derive_cloud_media_root("/115open/media/adult/inbox/JP"), "/115open/media/adult")
        self.assertEqual(derive_cloud_media_root("/115open/media/adult"), "/115open/media/adult")

        class FakeAVdb:
            def list_ltx_articles(self, ltx_keywords=None):
                return {"ABC-116": [{"tid": 9001, "number": "ABC-116", "title": "ABC-116 LTX"}]}

            def list_ltx_downloaded_numbers(self, ltx_keywords=None):
                return set()

            def submit_download(self, tid, downloader, save_path):
                return {"ok": True}

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            in_dir = root / "in" / "JP"
            lib_dir = root / "lib" / "JP"
            in_dir.mkdir(parents=True)
            lib_dir.mkdir(parents=True)

            # Legacy library movie (NOT in inbox hardlink index, points directly to legacy /media/adult/JP/...)
            lib_movie_dir = lib_dir / "ABC" / "ABC-116 女优 2026"
            lib_movie_dir.mkdir(parents=True)
            old_strm = lib_movie_dir / "ABC-116-破解-C.strm"
            old_strm.write_text(
                "http://192.168.1.100:18003/?pickcode=old&sha1=AAAA/media/adult/JP/ABC/ABC-116%20%E5%A5%B3%E4%BC%98%202026/ABC-116-%E7%A0%B4%E8%A7%A3-C.mp4",
                encoding="utf-8",
            )
            old_strm.with_suffix(".nfo").write_text("<movie><dateadded>2026-08-01 10:00:00</dateadded></movie>", encoding="utf-8")
            old_mi = Path(str(old_strm) + ".media-info.json")
            old_mi.write_text("{}", encoding="utf-8")

            rule = ZoneRule(
                "/115open/云下载/adult/JP",
                "/115open/media/adult/inbox/JP",
                str(in_dir),
                str(lib_dir),
                "/115media/adult/JP",
                "JP",
            )
            idx = InodeIndex(root / "inode.db")
            idx.rebuild([rule])
            store = LtxUpgradeStore(root / "ltx.db")
            old_cloud = "/115open/media/adult/JP/ABC/ABC-116 女优 2026/ABC-116-破解-C.mp4"
            new_cloud = "/115open/media/adult/inbox/JP/ABC-116-LTX.mp4"
            dav = FakeDAV(
                {
                    "/115open/media/adult/JP/ABC/ABC-116 女优 2026": {"is_dir": True, "size": 0},
                    old_cloud: {"is_dir": False, "size": 5_900_000_000},
                    "/115open/media/adult/inbox/JP": {"is_dir": True, "size": 0},
                    new_cloud: {"is_dir": False, "size": 6_900_000_000},
                }
            )
            upgrader = LtxUpgrader(
                rules=[rule], store=store, index=idx, avdb=FakeAVdb(), dav=dav,
                dry_run=False, cutoff_date="2026-11-03", batch_limit=5,
            )

            # 1) Submit captures legacy old_cloud_path BEFORE wash deletes old_strm
            r_sub = upgrader.run()
            self.assertEqual(r_sub.submitted, 1)
            row = store.get("ABC-116")
            self.assertEqual(row["status"], "SUBMITTED")
            self.assertEqual(row["old_cloud_path"], old_cloud)

            # 2) Scraper washes: deletes old_strm and writes new LTX strm + valid NFO
            old_strm.unlink()
            new_strm = lib_movie_dir / "ABC-116-LTX破解.strm"
            new_strm.write_text(
                "http://192.168.1.100:18003/?pickcode=new&sha1=BBBB/media/adult/inbox/JP/ABC-116-LTX.mp4",
                encoding="utf-8",
            )
            new_strm.with_suffix(".nfo").write_text("<movie><title>ABC-116 LTX</title></movie>", encoding="utf-8")

            # 3) Emby fires library.deleted for old_strm -> Deleter hands off to LtxUpgrader immediately!
            delete_audits = []

            def on_wash(r, lib_p, siblings):
                rep = upgrader.complete_single_code(r, "ABC-116", candidate_dir=lib_p.parent)
                return rep.completed_replacements > 0

            deleter = SafeCloudDeleter(
                rules=[rule], index=idx, dav=dav, dry_run=False,
                cooldown_seconds=0, audit_fn=lambda rec: delete_audits.append(rec),
                on_wash_detected=on_wash,
            )
            res = deleter.handle_delete_event(
                "/115media/adult/JP/ABC/ABC-116 女优 2026/ABC-116-破解-C.strm",
                async_run=False,
            )
            self.assertEqual(res["status"], "HANDED_OFF_TO_LTX")
            # Two-ledger separation: NO noise entry in Emby delete audit table!
            self.assertEqual(len(delete_audits), 0)
            # LTX queue immediately COMPLETED, legacy 115 single file deleted, new 115 untouched, stale sidecar cleaned!
            self.assertEqual(store.get("ABC-116")["status"], "COMPLETED")
            self.assertNotIn(old_cloud, dav.tree)
            self.assertIn(new_cloud, dav.tree)
            self.assertIn("/115open/media/adult/JP/ABC/ABC-116 女优 2026", dav.tree)  # Dir NEVER deleted!
            self.assertFalse(old_mi.exists())


class TestPluginV211Features(unittest.TestCase):
    """Tests for v2.1.1: targeted notify routing, human health report, tab UI & post-LTX organize."""

    def test_targeted_notify_routing(self):
        from app.schemas.types import MessageType, NotificationChannel

        sent = []
        plugin = CloudAdultStrm()
        plugin.post_message = lambda **kwargs: sent.append(kwargs)

        # Default: follow MP global routing (no explicit channel, Plugin mtype)
        plugin.init_plugin({"enabled": True, "notify": True})
        plugin._send_notify("标题A", "内容A")
        self.assertEqual(len(sent), 1)
        self.assertNotIn("channel", sent[0])
        self.assertEqual(sent[0]["mtype"], MessageType.Plugin)

        # Targeted WeChat + Organize (bypasses WebPush/PushPlus without touching MP global switches)
        plugin.init_plugin({
            "enabled": True,
            "notify": True,
            "notify_channel": "Wechat",
            "notify_mtype": "Organize",
        })
        plugin._send_notify("标题B", "内容B")
        self.assertEqual(len(sent), 2)
        self.assertEqual(sent[1]["channel"], NotificationChannel.Wechat)
        self.assertEqual(sent[1]["mtype"], MessageType.Organize)

    def test_human_readable_health_notify_and_dashboard(self):
        report = {
            "checked_at": "2026-12-09 21:14:06",
            "indexed_links": 313,
            "total_issues": 46,
            "zones": [
                {
                    "zone": "JP:JP",
                    "inbox_total": 19,
                    "inbox_unlinked": 0,
                    "lib_total": 1164,
                    "missing_nfo": 0,
                    "bad_xml": 0,
                    "missing_poster": 0,
                },
                {
                    "zone": "EN:EN",
                    "inbox_total": 76,
                    "inbox_unlinked": 0,
                    "lib_total": 327,
                    "missing_nfo": 0,
                    "bad_xml": 0,
                    "missing_poster": 0,
                },
                {
                    "zone": "CN:CN",
                    "inbox_total": 218,
                    "inbox_unlinked": 0,
                    "lib_total": 240,
                    "missing_nfo": 0,
                    "bad_xml": 0,
                    "missing_poster": 46,
                },
            ],
        }
        text = CloudAdultStrm._format_health_notify_text(report)
        self.assertEqual(
            text,
            "━━━━━━━━━━━━━━\n"
            "🩺 巡检概览\n"
            "• 巡检时间：2026-12-09 21:14:06\n"
            "• 硬链索引：313 部｜待处理异常：46 项\n"
            "━━━━━━━━━━━━━━\n"
            "📂 各分区状态\n"
            "• JP：已入库 1164 部（硬链 19 / 漏刮 0）｜✅ 全部正常\n"
            "• EN：已入库 327 部（硬链 76 / 漏刮 0）｜✅ 全部正常\n"
            "• CN：已入库 240 部（硬链 218 / 漏刮 0）｜⚠️ 缺封面 46",
        )
        self.assertNotIn("入箱", text)
        self.assertNotIn("JP:JP", text)
        self.assertNotIn("**", text)

    def test_form_layout_clean_top_and_tabbed_triggers(self):
        plugin = CloudAdultStrm()
        plugin.init_plugin({"enabled": True})
        form, defaults = plugin.get_form()
        self.assertEqual(defaults["notify_channel"], "")
        self.assertEqual(defaults["notify_mtype"], "Plugin")

        vform_children = form[0]["content"]
        # Top row has only 2 switches: enabled & notify
        top_models = [
            col["content"][0]["props"]["model"]
            for col in vform_children[0]["content"]
        ]
        self.assertEqual(top_models, ["enabled", "notify"])

        # Second row has notify_channel & notify_mtype
        notify_row_models = [
            col["content"][0]["props"]["model"]
            for col in vform_children[1]["content"]
        ]
        self.assertEqual(notify_row_models, ["notify_channel", "notify_mtype"])

        # Verify each one-shot trigger lives inside its corresponding tab
        def _collect_models(node):
            found = []
            if isinstance(node, dict):
                props = node.get("props") or {}
                if "model" in props:
                    found.append(props["model"])
                for child in node.get("content") or []:
                    found.extend(_collect_models(child))
            return found

        vwindow = [c for c in vform_children if c.get("component") == "VWindow"][0]
        tabs_by_val = {item["props"]["value"]: _collect_models(item) for item in vwindow["content"]}
        self.assertIn("run_organize_now", tabs_by_val["organize"])
        self.assertIn("run_inspect_now", tabs_by_val["inspect"])
        self.assertIn("run_ltx_now", tabs_by_val["ltx"])

    def test_post_ltx_organize_followup_triggers_and_cancels(self):
        import threading as _threading
        import time as _time
        from cloudadultstrm.ltx_upgrader import LtxUpgradeStore

        with tempfile.TemporaryDirectory() as tmp:
            plugin = CloudAdultStrm()
            plugin.POST_LTX_ORGANIZE_DELAYS = (0.01, 0.03, 0.05)
            plugin.init_plugin({"enabled": True, "organize_enabled": True})
            plugin._ltx_store = LtxUpgradeStore(Path(tmp) / "ltx_test.db")
            plugin._ltx_store.upsert(
                code="ABC-999", zone_name="JP:JP", reason="censored",
                status="SUBMITTED", old_library_path="/tmp/ABC-999.strm", detail="test",
            )

            calls = []
            done = _threading.Event()

            def _fake_org():
                calls.append(_time.monotonic())
                # Complete queue on 2nd run -> 3rd tick MUST exit early!
                if len(calls) == 2:
                    plugin._ltx_store.upsert(
                        code="ABC-999", zone_name="JP:JP", reason="censored",
                        status="COMPLETED", old_library_path="/tmp/ABC-999.strm", detail="done",
                    )
                    done.set()

            plugin.run_organize_task = _fake_org
            plugin._schedule_post_ltx_organize(1)
            self.assertTrue(done.wait(timeout=2.0))
            _time.sleep(0.15)
            # Ran tick 1 & tick 2, then skipped tick 3 automatically because SUBMITTED==0!
            self.assertEqual(len(calls), 2)

            # Cancellation via stop_service prevents further executions
            calls.clear()
            plugin._ltx_store.upsert(
                code="ABC-999", zone_name="JP:JP", reason="censored",
                status="SUBMITTED", old_library_path="/tmp/ABC-999.strm", detail="test2",
            )
            plugin.POST_LTX_ORGANIZE_DELAYS = (0.2, 0.4)
            plugin._schedule_post_ltx_organize(1)
            plugin.stop_service()
            _time.sleep(0.35)
            self.assertEqual(len(calls), 0)


    def test_v212_safe_empty_dir_cleanup_and_guards(self):
        dav = FakeDAV(
            {
                "/115open/云下载/adult/JP": {"is_dir": True, "size": 0},
                "/115open/云下载/adult/JP/IPX-776-UC": {"is_dir": True, "size": 0},
                "/115open/云下载/adult/JP/IPX-776-UC/nested": {"is_dir": True, "size": 0},
                "/115open/云下载/adult/JP/IPX-776-UC/nested/IPX-776-UC.mp4": {"is_dir": False, "size": 6_000_000_000},
                "/115open/云下载/adult/JP/IPX-776-UC/广告.html": {"is_dir": False, "size": 200},
                # Protected / non-empty folders MUST survive
                "/115open/云下载/adult/JP/QUARANTINE": {"is_dir": True, "size": 0},
                "/115open/云下载/adult/JP/has_hidden": {"is_dir": True, "size": 0},
                "/115open/云下载/adult/JP/has_hidden/.keep": {"is_dir": False, "size": 0},
                "/115open/media/adult/inbox/JP": {"is_dir": True, "size": 0},
            }
        )
        rule = ZoneRule(
            "/115open/云下载/adult/JP",
            "/115open/media/adult/inbox/JP",
            "/tmp/in",
            "/tmp/lib",
            "/115media/JP",
            "JP",
        )
        org = CloudOrganizer(dav)
        stats = org.run_zone(rule, dry_run=False)
        self.assertEqual(stats.moved, 1)
        self.assertEqual(stats.deleted, 1)
        self.assertEqual(stats.cleaned_dirs, 2)  # nested + IPX-776-UC collapsed bottom-up
        self.assertNotIn("/115open/云下载/adult/JP/IPX-776-UC/nested", dav.tree)
        self.assertNotIn("/115open/云下载/adult/JP/IPX-776-UC", dav.tree)
        # Staging root, QUARANTINE, and folder with hidden file MUST remain untouched
        self.assertIn("/115open/云下载/adult/JP", dav.tree)
        self.assertIn("/115open/云下载/adult/JP/QUARANTINE", dav.tree)
        self.assertIn("/115open/云下载/adult/JP/has_hidden", dav.tree)
        self.assertIn("/115open/media/adult/inbox/JP/IPX-776-UC.mp4", dav.tree)

        # Direct WebDAV safety refusals: cannot delete root itself or outside root
        with self.assertRaises(WebDAVError):
            dav.delete_empty_dir("/115open/云下载/adult/JP", allowed_root="/115open/云下载/adult/JP")
        with self.assertRaises(WebDAVError):
            dav.delete_empty_dir("/115open/media/adult/inbox/JP", allowed_root="/115open/云下载/adult/JP")
        # Non-empty dir returns False and stays intact
        self.assertFalse(
            dav.delete_empty_dir("/115open/云下载/adult/JP/has_hidden", allowed_root="/115open/云下载/adult/JP")
        )
        self.assertIn("/115open/云下载/adult/JP/has_hidden", dav.tree)


class TestPluginV216Features(unittest.TestCase):
    """Tests for v2.1.6: NFO meta, dual-track notifications & cross-folder actor-rename wash handoff."""

    def test_read_movie_nfo_meta_and_fallbacks(self):
        from cloudadultstrm.ltx_upgrader import read_movie_nfo_meta

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # 1) Standard NFO with single actor & premiered
            d1 = root / "JUR" / "JUR-289 栗山莉绪 2025"
            d1.mkdir(parents=True)
            s1 = d1 / "JUR-289-LTX破解.strm"
            s1.write_text("http://example/1", encoding="utf-8")
            s1.with_suffix(".nfo").write_text(
                "<movie><actor><name>栗山莉绪</name></actor><premiered>2025-04-21</premiered><year>2025</year></movie>",
                encoding="utf-8",
            )
            self.assertEqual(
                read_movie_nfo_meta(s1, code="JUR-289"),
                {"actors": "栗山莉绪", "release_date": "2025-04-21"},
            )

            # 2) >=3 actors truncated + tagline date extraction + dedup
            d2 = root / "PRED" / "PRED-999 多人 2024"
            d2.mkdir(parents=True)
            s2 = d2 / "PRED-999.strm"
            s2.write_text("http://example/2", encoding="utf-8")
            s2.with_suffix(".nfo").write_text(
                "<movie>"
                "<actor><name>演员A</name></actor>"
                "<actor><name>演员B</name></actor>"
                "<actor><name>演员A</name></actor>"
                "<actor><name>演员C</name></actor>"
                "<tagline>发行日期: 2024-11-09</tagline>"
                "</movie>",
                encoding="utf-8",
            )
            self.assertEqual(
                read_movie_nfo_meta(s2, code="PRED-999"),
                {"actors": "演员A、演员B 等3人", "release_date": "2024-11-09"},
            )

            # 3) Missing NFO -> folder-name fallback '{CODE} {ACTORS} {YEAR}'
            d3 = root / "JUR" / "JUR-205 めぐり（藤浦めぐ）,大槻响 2025"
            d3.mkdir(parents=True)
            s3 = d3 / "JUR-205-C.strm"
            s3.write_text("http://example/3", encoding="utf-8")
            self.assertEqual(
                read_movie_nfo_meta(s3, code="JUR-205"),
                {"actors": "めぐり（藤浦めぐ）、大槻响", "release_date": "2025"},
            )

            # 4) Unrelated folder name without code should NOT leak brand dir as actor
            d4 = root / "JUR"
            s4 = d4 / "NOPE.strm"
            s4.write_text("http://example/4", encoding="utf-8")
            self.assertEqual(
                read_movie_nfo_meta(s4, code="JUR-111"),
                {"actors": "未知", "release_date": "未知"},
            )

    def test_ltx_report_single_complete_and_organize_notifications(self):
        from dataclasses import dataclass as _dc, field as _fld
        import cloudadultstrm as cas_mod
        from cloudadultstrm.ltx_upgrader import LtxRunReport

        @_dc
        class _FakeBlock:
            title: str | None = None
            text: str | None = None

        @_dc
        class _FakeContent:
            title: str | None = None
            blocks: list = _fld(default_factory=list)

        rep = LtxRunReport(
            scanned_movies=1140,
            candidates_found=8,
            review_items=0,
            submitted=2,
            completed_replacements=1,
            errors=0,
            events=[
                {
                    "code": "IPZZ-727",
                    "status": "COMPLETED",
                    "actors": "佐佐木纱希",
                    "release_date": "2025-08-12",
                    "new_name": "IPZZ-727-LTX破解.strm",
                    "cleaned": "老库115源文件",
                    "detail": "新版 IPZZ-727-LTX破解.strm 已入库，已安全清理：老库115源文件",
                },
                {
                    "code": "CAWB-060",
                    "status": "SUBMITTED",
                    "actors": "伊藤舞雪",
                    "release_date": "2026-11-02",
                    "upgrade_label": "有码 → LTX",
                },
                {
                    "code": "JUR-289",
                    "status": "SUBMITTED",
                    "actors": "栗山莉绪",
                    "release_date": "2025-04-21",
                    "upgrade_label": "老破解 → LTX",
                },
            ],
        )

        title, text, blocks = CloudAdultStrm._format_ltx_report_notify(
            rep, dry_run=False, scheduled_followup=True, delays=(120.0, 600.0)
        )
        self.assertEqual(title, "115成人STRM管家 · LTX 破解洗版报告")
        self.assertIn("🚀 本次推送清单（2 部）", text)
        self.assertIn("1. CAWB-060｜伊藤舞雪", text)
        self.assertIn("发行 2026-11-02 · 有码 → LTX", text)
        self.assertIn("2. JUR-289｜栗山莉绪", text)
        self.assertIn("✅ 顺带结清上批在途（1 部）", text)
        self.assertIn("• IPZZ-727｜佐佐木纱希（发行 2025-08-12）", text)
        self.assertIn("⏱️ 后续跟进：下载完成后自动整理转移（10 分钟内分 2 次轮询检测）", text)
        self.assertNotIn("**", text)
        self.assertNotIn("###", text)
        self.assertTrue(any(b[0] == "CAWB-060 · 伊藤舞雪" for b in blocks))

        # When no completed_events and no errors, hide those sections
        rep_clean = LtxRunReport(
            scanned_movies=50,
            candidates_found=1,
            submitted=1,
            events=[
                {
                    "code": "CAWB-060",
                    "status": "SUBMITTED",
                    "actors": "伊藤舞雪",
                    "release_date": "2026-11-02",
                    "upgrade_label": "有码 → LTX",
                }
            ],
        )
        _, text_clean, _ = CloudAdultStrm._format_ltx_report_notify(
            rep_clean, dry_run=False, scheduled_followup=False, delays=()
        )
        self.assertNotIn("顺带结清", text_clean)
        self.assertNotIn("异常明细", text_clean)
        self.assertNotIn("后续跟进", text_clean)

        # Default 5-stage schedule renders as 2 小时内分 5 次轮询检测
        _, text_default_relay, _ = CloudAdultStrm._format_ltx_report_notify(
            rep_clean,
            dry_run=False,
            scheduled_followup=True,
            delays=CloudAdultStrm.POST_LTX_ORGANIZE_DELAYS,
        )
        self.assertIn("⏱️ 后续跟进：下载完成后自动整理转移（2 小时内分 5 次轮询检测）", text_default_relay)

        # Single complete notification
        s_title, s_text, s_blocks = CloudAdultStrm._format_ltx_single_complete_notify(
            "JUR-289", rep.events[0]
        )
        self.assertEqual(s_title, "115成人STRM管家 · 洗版完成（JUR-289）")
        self.assertIn("• 演员：佐佐木纱希", s_text)
        self.assertIn("• 发行：2025-08-12", s_text)
        self.assertIn("• 新版入库：IPZZ-727-LTX破解.strm", s_text)
        self.assertEqual(len(s_blocks), 2)

        from cloudadultstrm.models import OrganizeStats
        # Organize notification with moved list > 10 items + quarantine
        stats = OrganizeStats(moved=12, deleted=3, cleaned_dirs=1, quarantined=1)
        for i in range(12):
            stats.events.append(
                {
                    "action": "MOVE_OK",
                    "src": f"/115open/云下载/9KG/JP/A-{i:03d}.mp4",
                    "dest": f"/115open/media/9KG/9KG_input/JP/A-{i:03d}-LTX.mp4",
                }
            )
        stats.events.append({"action": "UNPARSED", "src": "/115open/云下载/9KG/JP/unknown.mp4"})
        o_title, o_text, _ = CloudAdultStrm._format_organize_notify(stats, dry_run=False)
        self.assertEqual(o_title, "115成人STRM管家 · 云端整理")
        self.assertIn("📦 本次入库文件（12 部）", o_text)
        self.assertIn("• A-000-LTX.mp4", o_text)
        self.assertIn("… 等共 12 部", o_text)
        self.assertIn("⚠️ 待人工确认", o_text)

        # Verify rich_content is passed when NotificationContent is available
        orig_nc, orig_nb = cas_mod.NotificationContent, cas_mod.NotificationBlock
        try:
            cas_mod.NotificationContent = _FakeContent
            cas_mod.NotificationBlock = _FakeBlock
            sent = []
            plugin = CloudAdultStrm()
            plugin.post_message = lambda **kw: sent.append(kw)
            plugin.init_plugin({"enabled": True, "notify": True})
            plugin._send_notify(title, text, blocks=blocks)
            self.assertEqual(len(sent), 1)
            self.assertIsInstance(sent[0]["rich_content"], _FakeContent)
            self.assertEqual(len(sent[0]["rich_content"].blocks), len(blocks))
        finally:
            cas_mod.NotificationContent = orig_nc
            cas_mod.NotificationBlock = orig_nb

    def test_cross_folder_actor_rename_wash_handoff_and_deleter_notify(self):
        from cloudadultstrm.ltx_upgrader import LtxUpgradeStore, LtxUpgrader

        class FakeAVdb:
            def list_ltx_articles(self, ltx_keywords=None):
                return {"JUR-205": [{"tid": 6424685, "number": "JUR-205", "title": "JUR-205 LTX"}]}

            def list_ltx_downloaded_numbers(self, ltx_keywords=None):
                return set()

            def submit_download(self, tid, downloader, save_path):
                return {"ok": True}

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            in_dir = root / "in" / "JP"
            lib_dir = root / "lib" / "JP"
            in_dir.mkdir(parents=True)
            lib_dir.mkdir(parents=True)

            # Old library movie in Japanese actor folder
            old_dir = lib_dir / "JUR" / "JUR-205 めぐり（藤浦めぐ）,大槻响 2025"
            old_dir.mkdir(parents=True)
            old_strm = old_dir / "JUR-205-C.strm"
            old_strm.write_text(
                "http://192.168.1.100:18003/?pickcode=old&sha1=AAAA/media/adult/JP/JUR/JUR-205/JUR-205-C.mp4",
                encoding="utf-8",
            )
            old_strm.with_suffix(".nfo").write_text(
                "<movie><actor><name>藤浦惠</name></actor><premiered>2025-03-24</premiered></movie>",
                encoding="utf-8",
            )
            old_mi = Path(str(old_strm) + ".media-info.json")
            old_mi.write_text("{}", encoding="utf-8")

            # Real delete candidate in another brand folder (should still delete normally)
            del_dir = lib_dir / "ABC" / "ABC-777 女优 2026"
            del_dir.mkdir(parents=True)
            del_inbox = in_dir / "ABC-777-LTX.strm"
            del_inbox.write_text(
                "http://192.168.1.100:18003/?pickcode=del&sha1=CCCC/media/adult/inbox/JP/ABC-777-LTX.mp4",
                encoding="utf-8",
            )
            del_lib = del_dir / "ABC-777-LTX破解.strm"
            os.link(del_inbox, del_lib)

            rule = ZoneRule(
                "/115open/云下载/adult/JP",
                "/115open/media/adult/inbox/JP",
                str(in_dir),
                str(lib_dir),
                "/115media/adult/JP",
                "JP",
            )
            idx = InodeIndex(root / "inode.db")
            idx.rebuild([rule])
            store = LtxUpgradeStore(root / "ltx.db")
            old_cloud = "/115open/media/adult/JP/JUR/JUR-205/JUR-205-C.mp4"
            new_cloud = "/115open/media/adult/inbox/JP/JUR-205-LTX.mp4"
            del_cloud = "/115open/media/adult/inbox/JP/ABC-777-LTX.mp4"
            dav = FakeDAV(
                {
                    "/115open/media/adult/JP/JUR/JUR-205": {"is_dir": True, "size": 0},
                    old_cloud: {"is_dir": False, "size": 5_000_000_000},
                    "/115open/media/adult/inbox/JP": {"is_dir": True, "size": 0},
                    new_cloud: {"is_dir": False, "size": 6_800_000_000},
                    del_cloud: {"is_dir": False, "size": 4_200_000_000},
                }
            )

            upgrader = LtxUpgrader(
                rules=[rule], store=store, index=idx, avdb=FakeAVdb(), dav=dav,
                dry_run=False, batch_limit=5,
            )
            r_sub = upgrader.run()
            self.assertEqual(r_sub.submitted, 1)

            # Scraper washes into a DIFFERENT sibling folder with translated actor name, leaving old_dir without .strm!
            old_strm.unlink()
            new_dir = lib_dir / "JUR" / "JUR-205 藤浦惠,大槻响 2025"
            new_dir.mkdir(parents=True)
            new_strm = new_dir / "JUR-205-LTX破解.strm"
            new_strm.write_text(
                "http://192.168.1.100:18003/?pickcode=new&sha1=BBBB/media/adult/inbox/JP/JUR-205-LTX.mp4",
                encoding="utf-8",
            )
            new_strm.with_suffix(".nfo").write_text(
                "<movie>"
                "<actor><name>藤浦惠</name></actor>"
                "<actor><name>大槻响</name></actor>"
                "<premiered>2025-03-24</premiered>"
                "</movie>",
                encoding="utf-8",
            )

            plugin = CloudAdultStrm()
            sent_notifs = []
            plugin.post_message = lambda **kw: sent_notifs.append(kw)
            plugin.init_plugin({"enabled": True, "notify": True, "ltx_enabled": True, "ltx_dry_run": False})
            plugin._rules = [rule]
            plugin._index = idx
            plugin._ltx_store = store
            plugin._build_dav = lambda: dav

            delete_audits = []
            deleter = SafeCloudDeleter(
                rules=[rule], index=idx, dav=dav, dry_run=False,
                cooldown_seconds=0,
                audit_fn=lambda rec: delete_audits.append(rec),
                notify_fn=plugin._send_notify,
                on_wash_detected=plugin._on_wash_handoff_to_ltx,
            )
            res = deleter.handle_delete_event(
                "/115media/adult/JP/JUR/JUR-205 めぐり（藤浦めぐ）,大槻响 2025/JUR-205-C.strm",
                async_run=False,
            )
            self.assertEqual(res["status"], "HANDED_OFF_TO_LTX")
            self.assertEqual(len(delete_audits), 0)
            self.assertEqual(store.get("JUR-205")["status"], "COMPLETED")
            self.assertNotIn(old_cloud, dav.tree)
            self.assertIn(new_cloud, dav.tree)
            self.assertFalse(old_mi.exists())
            self.assertEqual(len(sent_notifs), 1)
            self.assertIn("洗版完成（JUR-205）", sent_notifs[0]["title"])
            self.assertIn("藤浦惠、大槻响", sent_notifs[0]["text"])
            self.assertIn("2025-03-24", sent_notifs[0]["text"])

            # Genuine deletion with no matching sibling folder MUST still delete cloud file normally
            del_lib.unlink()
            res_del = deleter.handle_delete_event(
                "/115media/adult/JP/ABC/ABC-777 女优 2026/ABC-777-LTX破解.strm",
                item_name="ABC-777",
                async_run=False,
            )
            self.assertEqual(res_del["status"], "DELETE_OK")
            self.assertNotIn(del_cloud, dav.tree)
            self.assertEqual(len(sent_notifs), 2)
            self.assertIn("🗑️ 清理结果", sent_notifs[1]["text"])
            self.assertIn("• 已删 115：", sent_notifs[1]["text"])


class TestPluginV217Dashboard(unittest.TestCase):
    def test_webdav_delete_file_with_size_and_deleter_records_size(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            in_dir = root / "in" / "JP"
            lib_dir = root / "lib" / "JP" / "ABC" / "ABC-888 女优 2026"
            in_dir.mkdir(parents=True)
            lib_dir.mkdir(parents=True)

            inbox_strm = in_dir / "ABC-888-LTX.strm"
            cloud_path = "/115open/media/adult/inbox/JP/ABC-888-LTX.mp4"
            inbox_strm.write_text(f"http://127.0.0.1:18003/?pickcode=x&sha1=1{cloud_path}", encoding="utf-8")
            lib_strm = lib_dir / "ABC-888-LTX破解.strm"
            os.link(inbox_strm, lib_strm)

            rule = ZoneRule(
                "/115open/云下载/adult/JP",
                "/115open/media/adult/inbox/JP",
                str(in_dir),
                str(root / "lib" / "JP"),
                "/115media/adult/JP",
                "JP",
            )
            idx = InodeIndex(root / "inode.db")
            idx.rebuild([rule])
            dav = FakeDAV({cloud_path: {"is_dir": False, "size": 4_294_967_296}})

            # Test delete_file_with_size directly on dry_run and missing file
            ok_dry, sz_dry = dav.delete_file_with_size(cloud_path, dry_run=True)
            self.assertTrue(ok_dry)
            self.assertEqual(sz_dry, 4_294_967_296)
            self.assertEqual(dav.delete_file_with_size("/115open/nonexistent.mp4"), (False, 0))

            audits = []
            deleter = SafeCloudDeleter(
                rules=[rule], index=idx, dav=dav, dry_run=False,
                cooldown_seconds=0, audit_fn=lambda rec: audits.append(rec),
            )
            lib_strm.unlink()
            res = deleter.handle_delete_event(
                "/115media/adult/JP/ABC/ABC-888 女优 2026/ABC-888-LTX破解.strm",
                item_name="ABC-888 标题",
                async_run=False,
            )
            self.assertEqual(res["status"], "DELETE_OK")
            self.assertEqual(res["item_name"], "ABC-888 标题")
            self.assertEqual(res["cloud_size"], 4_294_967_296)
            self.assertEqual(len(audits), 1)
            self.assertNotIn(cloud_path, dav.tree)

    def test_v217_collapsible_history_panels_and_clean_delete_display(self):
        from cloudadultstrm.ltx_upgrader import LtxUpgradeStore

        def _collect_texts(node):
            out = []
            if isinstance(node, dict):
                if node.get("text"):
                    out.append(str(node["text"]))
                for child in node.get("content") or []:
                    out.extend(_collect_texts(child))
            elif isinstance(node, list):
                for item in node:
                    out.extend(_collect_texts(item))
            return out

        with tempfile.TemporaryDirectory() as tmp:
            plugin = CloudAdultStrm()
            plugin.init_plugin({"enabled": True})
            store = LtxUpgradeStore(Path(tmp) / "ltx.db")
            store.upsert(
                code="SSIS-001", zone_name="JP:JP", reason="censored",
                status="COMPLETED", old_library_path="/tmp/SSIS-001.strm", detail="已清洗",
            )
            plugin._ltx_store = store

            store_data = {
                "last_health_report": {
                    "checked_at": "2026-12-14 14:00:00",
                    "indexed_links": 120,
                    "total_issues": 0,
                    "zones": [
                        {
                            "zone": "JP:JP", "lib_total": 100, "inbox_total": 80,
                            "inbox_unlinked": 0, "missing_nfo": 0, "bad_xml": 0, "missing_poster": 0,
                        }
                    ],
                },
                "delete_audit": [
                    {
                        "time": "2026-12-14 02:24:14",
                        "status": "DELETE_OK",
                        "zone": "JP:JP",
                        "library_path": "/资源下载/onestrm/media/9KG/JP/SGKI/SGKI-108 女优 2026/SGKI-108-UC.strm",
                        "cloud_path": "/115open/media/9KG/9KG_input/JP/SGKI-108-UC.mp4",
                        "item_name": "SGKI-108 女优 2026",
                        "cloud_size": int(5.5 * (1024 ** 3)),
                        "detail": "已同步删除 115 云端源文件，并清理本地原 STRM 文件",
                    },
                    {
                        "time": "2026-12-14 02:20:57",
                        "status": "DELETE_OK",
                        "zone": "JP:JP",
                        # Legacy record without item_name / cloud_size
                        "library_path": "",
                        "cloud_path": "/115open/media/9KG/9KG_input/JP/CJOD-124-LTX.mp4",
                        "detail": "已同步删除 115 云端源文件，并清理本地原 STRM 文件",
                    },
                    {
                        "time": "2026-12-11 15:39:11",
                        "status": "SKIP_NO_INDEX",
                        "zone": "JP:JP",
                        "library_path": "/资源下载/onestrm/media/9KG/JP/JUR/JUR-205 めぐり（藤浦めぐ）,大槻响 2025/JUR-205-C.strm",
                        "detail": "未命中硬链索引（可能为老库直存片源），已跳过",
                    },
                    {
                        "time": "2026-12-09 21:31:10",
                        "status": "SKIP_WASH_RECYCLE",
                        "zone": "JP:JP",
                        "library_path": "/资源下载/onestrm/media/9KG/JP/IPX/IPX-776 田中柠檬 2021/IPX-776-LTX破解-C.strm",
                        "detail": "检测到近期洗版回收记录（保护不删 115）",
                    },
                    {
                        "time": "2026-12-08 18:59:51",
                        "status": "DELETE_INBOX_ONLY",
                        "zone": "CN:CN",
                        "cloud_path": "/115open/media/9KG/9KG_input/CN/91CM-040.ts",
                        "detail": "115 网盘里已没有该视频，已顺手清掉本地残留的 STRM 文件",
                    },
                ],
                "last_organize_summary": {
                    "time": "2026-12-14 01:00:00",
                    "dry_run": False,
                    "moved": 2,
                    "deleted": 1,
                    "cleaned_dirs": 1,
                    "quarantined": 0,
                    "errors": 0,
                },
                "organize_audit": [
                    {
                        "time": "2026-12-14 01:00:00",
                        "action": "MOVE_OK",
                        "zone": "JP:JP",
                        "src": "/115open/云下载/9KG/JP/dir/SSIS-001.mp4",
                        "dest": "/115open/media/9KG/9KG_input/JP/SSIS-001.mp4",
                        "detail": "已移入待刮削目录",
                    }
                ],
                "last_ltx_summary": {"time": "2026-12-13 15:30:00", "dry_run": False},
            }
            plugin.get_data = lambda k: store_data.get(k)

            page = plugin.get_page()
            self.assertEqual(len(page), 2)
            # Top section: health VAlert + VTable stays expanded
            self.assertEqual(page[0]["content"][0]["content"][0]["component"], "VAlert")
            self.assertEqual(page[0]["content"][0]["content"][1]["component"], "VTable")

            # Second section: collapsible VExpansionPanels (collapsed by default)
            exp = page[1]["content"][0]["content"][0]
            self.assertEqual(exp["component"], "VExpansionPanels")
            self.assertTrue(exp["props"].get("multiple"))
            self.assertNotIn("modelValue", exp["props"])
            panels = exp["content"]
            self.assertEqual(len(panels), 3)

            # Panel 1: Emby 删片清 115
            del_title_texts = _collect_texts(panels[0]["content"][0])
            self.assertIn("Emby 删片清 115", del_title_texts)
            self.assertNotIn("共 5 条", del_title_texts)
            self.assertIn("已删云端 2", del_title_texts)
            self.assertIn("清残留 1", del_title_texts)
            self.assertIn("跳过 2", del_title_texts)
            self.assertIn("释放 5.50 GB", del_title_texts)
            self.assertIn("最近 12-14 02:24", del_title_texts)

            del_body_texts = _collect_texts(panels[0]["content"][1])
            self.assertIn("跳过无硬链strm", del_body_texts)
            self.assertNotIn("未删115·老库片源", del_body_texts)
            self.assertNotIn("未命中硬链索引", " ".join(del_body_texts))
            self.assertNotIn("已同步删除 115 云端源文件", " ".join(del_body_texts))
            self.assertIn("SGKI-108 女优 2026", del_body_texts)
            self.assertIn("115：SGKI-108-UC.mp4 · 释放 5.50 GB", del_body_texts)
            self.assertIn("CJOD-124-LTX.mp4", del_body_texts)
            self.assertIn("JUR-205 めぐり（藤浦めぐ）,大槻响 2025", del_body_texts)
            self.assertNotIn("/115open/media/9KG/9KG_input/JP/SGKI-108-UC.mp4", del_body_texts)

            # Panel 2: 云端清洗转移
            org_title_texts = _collect_texts(panels[1]["content"][0])
            self.assertIn("云端清洗转移", org_title_texts)
            self.assertNotIn("正式", org_title_texts)
            self.assertIn("已转移 1", org_title_texts)
            self.assertNotIn("清杂 1", org_title_texts)
            self.assertNotIn("清空目录 1", org_title_texts)
            org_body_texts = _collect_texts(panels[1]["content"][1])
            self.assertIn("2026-12-14", org_body_texts)
            self.assertIn("SSIS-001.mp4", org_body_texts)
            self.assertNotIn("/115open/media/9KG/9KG_input/JP/SSIS-001.mp4", org_body_texts)

            # Panel 3: LTX 破解洗版
            ltx_title_texts = _collect_texts(panels[2]["content"][0])
            self.assertIn("LTX 破解洗版", ltx_title_texts)
            self.assertIn("已完成 1", ltx_title_texts)
            self.assertNotIn("待推 0", ltx_title_texts)
            self.assertNotIn("已推送 0", ltx_title_texts)

            # Empty state still works cleanly
            plugin.get_data = lambda k: None
            plugin._ltx_store = None
            empty_page = plugin.get_page()
            self.assertEqual(len(empty_page), 1)
            self.assertIn("暂无运行数据", empty_page[0]["text"])

    def test_v218_ad_video_cannot_steal_movie_slot(self):
        from cloudadultstrm.sanitizer import DEFAULT_EXTRA_JUNK_KEYWORDS

        extras = [k.strip() for k in DEFAULT_EXTRA_JUNK_KEYWORDS.split(",") if k.strip()]
        dav = FakeDAV(
            {
                "/115open/云下载/adult/JP": {"is_dir": True, "size": 0},
                # 1) Exact real-world failure: 1.91MB game ad sorts alphabetically BEFORE 4k688.com@MIKR-139-LTX.mp4
                "/115open/云下载/adult/JP/MIKR-139-LTX": {"is_dir": True, "size": 0},
                "/115open/云下载/adult/JP/MIKR-139-LTX/18+游戏大全(996gg.cc)-七龍珠H版-三國志H版-三國群淫傳等.mp4": {
                    "is_dir": False,
                    "size": 2_001_226,
                },
                "/115open/云下载/adult/JP/MIKR-139-LTX/4k688.com@MIKR-139-LTX.mp4": {
                    "is_dir": False,
                    "size": 5_275_193_150,
                },
                # 2) Unknown-keyword 12MB ad inside code-named folder MUST still be caught by <40MB rule
                "/115open/云下载/adult/JP/PRED-905-LTX": {"is_dir": True, "size": 0},
                "/115open/云下载/adult/JP/PRED-905-LTX/000_promo.mp4": {
                    "is_dir": False,
                    "size": 12_000_000,
                },
                "/115open/云下载/adult/JP/PRED-905-LTX/4k688.com@PRED-905-LTX.mp4": {
                    "is_dir": False,
                    "size": 5_855_721_810,
                },
                # 3) 60MB non-keyword clip vs 5GB feature: largest-first ensures the feature wins the slot
                "/115open/云下载/adult/JP/PBD-533-LTX": {"is_dir": True, "size": 0},
                "/115open/云下载/adult/JP/PBD-533-LTX/000_sample.mp4": {
                    "is_dir": False,
                    "size": 60_000_000,
                },
                "/115open/云下载/adult/JP/PBD-533-LTX/4k688.com@PBD-533-LTX.mp4": {
                    "is_dir": False,
                    "size": 5_500_000_000,
                },
                # 4) Generic-named real 3GB video inside code folder STILL falls back to parent code
                "/115open/云下载/adult/JP/SSIS-123-LTX": {"is_dir": True, "size": 0},
                "/115open/云下载/adult/JP/SSIS-123-LTX/video.mp4": {
                    "is_dir": False,
                    "size": 3_200_000_000,
                },
                "/115open/media/adult/inbox/JP": {"is_dir": True, "size": 0},
            }
        )
        rule = ZoneRule(
            "/115open/云下载/adult/JP",
            "/115open/media/adult/inbox/JP",
            "/tmp/in",
            "/tmp/lib",
            "/115media/JP",
            "JP",
        )
        org = CloudOrganizer(dav, small_ad_mb=40, extra_junk_keywords=extras)
        stats = org.run_zone(rule, dry_run=False)

        self.assertEqual(stats.moved, 4)
        self.assertEqual(stats.deleted, 2)
        self.assertEqual(stats.exists, 1)  # 60MB 000_sample.mp4 hits SKIP_EXISTS AFTER 5.5GB feature wins!
        self.assertIn("/115open/media/adult/inbox/JP/MIKR-139-LTX.mp4", dav.tree)
        self.assertEqual(dav.tree["/115open/media/adult/inbox/JP/MIKR-139-LTX.mp4"]["size"], 5_275_193_150)
        self.assertIn("/115open/media/adult/inbox/JP/PRED-905-LTX.mp4", dav.tree)
        self.assertEqual(dav.tree["/115open/media/adult/inbox/JP/PRED-905-LTX.mp4"]["size"], 5_855_721_810)
        self.assertIn("/115open/media/adult/inbox/JP/PBD-533-LTX.mp4", dav.tree)
        self.assertEqual(dav.tree["/115open/media/adult/inbox/JP/PBD-533-LTX.mp4"]["size"], 5_500_000_000)
        self.assertIn("/115open/media/adult/inbox/JP/SSIS-123-LTX.mp4", dav.tree)
        self.assertEqual(dav.tree["/115open/media/adult/inbox/JP/SSIS-123-LTX.mp4"]["size"], 3_200_000_000)
        self.assertNotIn("/115open/云下载/adult/JP/MIKR-139-LTX", dav.tree)
        self.assertNotIn("/115open/云下载/adult/JP/PRED-905-LTX", dav.tree)
        self.assertNotIn("/115open/云下载/adult/JP/SSIS-123-LTX", dav.tree)

    def test_v218_organize_audit_compaction_dedup_and_display(self):
        def _collect_texts(node):
            out = []
            if isinstance(node, dict):
                if node.get("text"):
                    out.append(str(node["text"]))
                for child in node.get("content") or []:
                    out.extend(_collect_texts(child))
            elif isinstance(node, list):
                for item in node:
                    out.extend(_collect_texts(item))
            return out

        plugin = CloudAdultStrm()
        plugin.init_plugin({"enabled": True})

        # 1) _compact_organize_run_events folds companion junk + empty dir into MOVE_OK & sorts by priority
        raw_events = [
            {"time": "2026-12-14 15:32:17", "action": "MOVE_OK", "zone": "JP:JP", "src": "/115open/云下载/9KG/JP/JUR-390-LTX/489155.com@JUR-390-LTX.mp4", "dest": "/115open/media/9KG/9KG_input/JP/JUR-390-LTX.mp4", "detail": ""},
            {"time": "2026-12-14 15:32:18", "action": "DEL_JUNK", "zone": "JP:JP", "src": "/115open/云下载/9KG/JP/JUR-390-LTX/ad1.html", "dest": "", "detail": ""},
            {"time": "2026-12-14 15:32:18", "action": "DEL_JUNK", "zone": "JP:JP", "src": "/115open/云下载/9KG/JP/JUR-390-LTX/ad2.txt", "dest": "", "detail": ""},
            {"time": "2026-12-14 15:32:19", "action": "SKIP_EXISTS", "zone": "JP:JP", "src": "/115open/云下载/9KG/JP/PRED-905-LTX/4k688.com@PRED-905-LTX.mp4", "dest": "/115open/media/9KG/9KG_input/JP/PRED-905-LTX.mp4", "detail": ""},
            {"time": "2026-12-14 15:32:19", "action": "ERROR", "zone": "JP:JP", "src": "/115open/云下载/9KG/JP/bad.mp4", "dest": "", "detail": "timeout"},
            {"time": "2026-12-14 15:32:19", "action": "DEL_EMPTY_DIR", "zone": "JP:JP", "src": "/115open/云下载/9KG/JP/JUR-390-LTX", "dest": "", "detail": ""},
        ]
        compacted = plugin._compact_organize_run_events(raw_events)
        self.assertEqual([e["action"] for e in compacted], ["ERROR", "MOVE_OK", "SKIP_EXISTS"])
        self.assertEqual(compacted[1]["detail"], "顺带清杂 2 项 · 清空目录 1 个")

        # 2) _append_organize_audit deduplicates persistent SKIP_EXISTS & auto-clears upon real MOVE_OK
        store = {}
        plugin.get_data = lambda k: store.get(k)
        plugin.save_data = lambda k, v: store.__setitem__(k, v)

        skip_rec = {
            "time": "2026-12-14 08:00:02",
            "action": "SKIP_EXISTS",
            "zone": "JP:JP",
            "src": "/115open/云下载/9KG/JP/PRED-905-LTX/4k688.com@PRED-905-LTX.mp4",
            "dest": "/115open/media/9KG/9KG_input/JP/PRED-905-LTX.mp4",
            "detail": "",
        }
        plugin._append_organize_audit([dict(skip_rec)])
        plugin._append_organize_audit([{**skip_rec, "time": "2026-12-14 12:00:02"}])
        plugin._append_organize_audit([{**skip_rec, "time": "2026-12-14 15:32:19"}])
        cur = store["organize_audit"]
        self.assertEqual(len(cur), 1)
        self.assertEqual(cur[0]["skip_count"], 3)
        self.assertIn("已连续跳过 3 次", cur[0]["detail"])

        # Real move to same dest clears stale SKIP_EXISTS!
        plugin._append_organize_audit([
            {
                "time": "2026-12-14 16:05:00",
                "action": "MOVE_OK",
                "zone": "JP:JP",
                "src": "/115open/云下载/9KG/JP/PRED-905-LTX/4k688.com@PRED-905-LTX.mp4",
                "dest": "/115open/media/9KG/9KG_input/JP/PRED-905-LTX.mp4",
                "detail": "顺带清空目录 1 个",
            }
        ])
        cur = store["organize_audit"]
        self.assertEqual(len(cur), 1)
        self.assertEqual(cur[0]["action"], "MOVE_OK")

        # 3) Legacy v2.1.7 uncompacted DB rows render cleanly in get_page() without mutating input
        legacy_audit = [
            {"time": "2026-12-14 15:32:19", "action": "DEL_EMPTY_DIR", "zone": "JP:JP", "src": "/115open/云下载/9KG/JP/JUR-390-LTX", "dest": "", "detail": "清理残留空文件夹"},
            {"time": "2026-12-14 15:32:19", "action": "SKIP_EXISTS", "zone": "JP:JP", "src": "/115open/云下载/9KG/JP/PRED-905-LTX/4k688.com@PRED-905-LTX.mp4", "dest": "/115open/media/9KG/9KG_input/JP/PRED-905-LTX.mp4", "detail": ""},
            {"time": "2026-12-14 15:32:18", "action": "DEL_JUNK", "zone": "JP:JP", "src": "/115open/云下载/9KG/JP/JUR-390-LTX/聚合全网.html", "dest": "", "detail": ""},
            {"time": "2026-12-14 15:32:17", "action": "MOVE_OK", "zone": "JP:JP", "src": "/115open/云下载/9KG/JP/JUR-390-LTX/489155.com@JUR-390-LTX.mp4", "dest": "/115open/media/9KG/9KG_input/JP/JUR-390-LTX.mp4", "detail": ""},
            {"time": "2026-12-14 12:00:02", "action": "SKIP_EXISTS", "zone": "JP:JP", "src": "/115open/云下载/9KG/JP/PRED-905-LTX/4k688.com@PRED-905-LTX.mp4", "dest": "/115open/media/9KG/9KG_input/JP/PRED-905-LTX.mp4", "detail": ""},
            {"time": "2026-12-14 08:00:02", "action": "SKIP_EXISTS", "zone": "JP:JP", "src": "/115open/云下载/9KG/JP/PRED-905-LTX/4k688.com@PRED-905-LTX.mp4", "dest": "/115open/media/9KG/9KG_input/JP/PRED-905-LTX.mp4", "detail": ""},
        ]
        store = {
            "organize_audit": legacy_audit,
            "last_organize_summary": {"time": "2026-12-14 15:32:19", "dry_run": False, "moved": 1, "exists": 1, "quarantined": 0, "errors": 0},
        }
        page = plugin.get_page()
        panel = page[0]["content"][0]["content"][0]["content"][0]
        title_texts = _collect_texts(panel["content"][0])
        self.assertIn("已转移 1", title_texts)
        self.assertIn("滞留撞名 1", title_texts)

        tbody_rows = panel["content"][1]["content"][0]["content"][0]["content"][1]["content"][0]["content"][1]["content"]
        self.assertEqual(len(tbody_rows), 2)
        row0_texts = _collect_texts(tbody_rows[0])
        row1_texts = _collect_texts(tbody_rows[1])
        self.assertIn("已清洗转移", row0_texts)
        self.assertIn("15:32", row0_texts)
        self.assertIn("JUR-390-LTX.mp4", row0_texts)
        self.assertIn("顺带清杂 1 项 · 清空目录 1 个", row0_texts)
        self.assertIn("目标已存在", row1_texts)
        self.assertIn("PRED-905-LTX.mp4", row1_texts)
        self.assertTrue(any("已连续跳过 3 次" in t for t in row1_texts))
        self.assertNotIn("清理残留空文件夹", " ".join(row0_texts + row1_texts))

    def test_v219_unified_clean_chips_and_daily_nested_panels(self):
        from cloudadultstrm.ltx_upgrader import LtxUpgradeStore

        def _collect_texts(node):
            out = []
            if isinstance(node, dict):
                if node.get("text"):
                    out.append(str(node["text"]))
                for child in node.get("content") or []:
                    out.extend(_collect_texts(child))
            elif isinstance(node, list):
                for item in node:
                    out.extend(_collect_texts(item))
            return out

        with tempfile.TemporaryDirectory() as tmp:
            plugin = CloudAdultStrm()
            plugin.init_plugin({"enabled": True, "delete_dry_run": False})
            store = LtxUpgradeStore(Path(tmp) / "ltx.db")
            # Day 14 COMPLETED, Day 12 COMPLETED + SUBMITTED (using completed_at / submitted_at)
            store.upsert(
                code="JUR-390", zone_name="JP:JP", reason="censored",
                status="COMPLETED", old_library_path="/tmp/JUR-390.strm",
                completed_at="2026-12-14 15:36:14", detail="新版已入库",
            )
            store.upsert(
                code="SONE-500", zone_name="JP:JP", reason="old_crack",
                status="COMPLETED", old_library_path="/tmp/SONE-500.strm",
                completed_at="2026-12-12 09:20:00", detail="老破解已替换",
            )
            store.upsert(
                code="MIDA-111", zone_name="JP:JP", reason="censored",
                status="SUBMITTED", old_library_path="/tmp/MIDA-111.strm",
                submitted_at="2026-12-12 08:15:00", detail="等待离线",
            )
            plugin._ltx_store = store

            data_map = {
                "delete_audit": [
                    {
                        "time": "2026-12-14 02:24:14", "status": "DELETE_OK", "zone": "JP:JP",
                        "library_path": "/lib/JP/SGKI/SGKI-108 女优 2026/SGKI-108.strm",
                        "cloud_path": "/115open/media/9KG/9KG_input/JP/SGKI-108.mp4",
                        "cloud_size": 4 * (1024 ** 3),
                    },
                    {
                        "time": "2026-12-13 11:05:00", "status": "SKIP_NO_INDEX", "zone": "JP:JP",
                        "library_path": "/lib/JP/JUR/JUR-205/JUR-205.strm",
                    },
                ],
                "organize_audit": [
                    {
                        "time": "2026-12-14 16:10:08", "action": "MOVE_OK", "zone": "JP:JP",
                        "src": "/115open/云下载/9KG/JP/PBD-533-LTX/PBD-533-LTX.mp4",
                        "dest": "/115open/media/9KG/9KG_input/JP/PBD-533-LTX.mp4",
                        "detail": "顺带清空目录 1 个",
                    },
                    {
                        "time": "2026-12-13 08:00:02", "action": "MOVE_OK", "zone": "JP:JP",
                        "src": "/115open/云下载/9KG/JP/ABF-406-UC/ABF-406-UC.mp4",
                        "dest": "/115open/media/9KG/9KG_input/JP/ABF-406-UC.mp4",
                        "detail": "",
                    },
                ],
                "last_organize_summary": {"time": "2026-12-14 16:10:18", "dry_run": False, "moved": 1, "exists": 0},
                "last_ltx_summary": {"time": "2026-12-14 15:36:14", "dry_run": False},
            }
            plugin.get_data = lambda k: data_map.get(k)

            page = plugin.get_page()
            panels = page[0]["content"][0]["content"][0]["content"]
            self.assertEqual(len(panels), 3)

            # 1) Normal mode: NO "正式", NO "共 N 条", NO "= 0" chips across all 3 outer titles
            all_outer_titles = _collect_texts([p["content"][0] for p in panels])
            self.assertNotIn("正式", all_outer_titles)
            self.assertNotIn("演练", all_outer_titles)
            self.assertFalse(any(t.startswith("共 ") for t in all_outer_titles))
            self.assertFalse(any(t.endswith(" 0") for t in all_outer_titles))

            # 2) All 3 panels contain nested daily VExpansionPanels ordered descending
            for p_idx, expected_days in [(0, ["2026-12-14", "2026-12-13"]), (1, ["2026-12-14", "2026-12-13"]), (2, ["2026-12-14", "2026-12-12"])]:
                inner = panels[p_idx]["content"][1]["content"][0]
                self.assertEqual(inner["component"], "VExpansionPanels")
                self.assertTrue(inner["props"].get("multiple"))
                self.assertNotIn("modelValue", inner["props"])
                day_panels = inner["content"]
                self.assertEqual([_collect_texts(dp["content"][0])[0] for dp in day_panels], expected_days)

            # Check per-day chips and HH:MM row timestamp inside Day 2026-12-14 of Panel 1 & Panel 3
            del_day0_texts = _collect_texts(panels[0]["content"][1]["content"][0]["content"][0])
            self.assertIn("已删云端 1", del_day0_texts)
            self.assertIn("02:24", del_day0_texts)
            self.assertNotIn("12-14 02:24", del_day0_texts)

            ltx_day1_texts = _collect_texts(panels[2]["content"][1]["content"][0]["content"][1])
            self.assertIn("已完成 1", ltx_day1_texts)
            self.assertIn("已推送 1", ltx_day1_texts)
            self.assertIn("09:20", ltx_day1_texts)
            self.assertIn("SONE-500", ltx_day1_texts)

            # 3) Numeric epoch fallback works for LTX timestamps too
            day_s, hm_s, _ = plugin._extract_date_and_hm(1797236004.9)
            self.assertTrue(day_s.startswith("2026-"))
            self.assertNotEqual(hm_s, "-")

            # 4) Dry-run mode DOES display "演练" badge when active
            plugin._delete_dry_run = True
            data_map["last_organize_summary"]["dry_run"] = True
            data_map["last_ltx_summary"]["dry_run"] = True
            dry_page = plugin.get_page()
            dry_panels = dry_page[0]["content"][0]["content"][0]["content"]
            for dp in dry_panels:
                self.assertIn("演练", _collect_texts(dp["content"][0]))

    def test_v2110_daily_header_code_previews(self):
        from cloudadultstrm.ltx_upgrader import LtxUpgradeStore

        def _collect_nodes_with_title(node):
            out = []
            if isinstance(node, dict):
                if node.get("text"):
                    out.append((str(node["text"]), (node.get("props") or {}).get("title", "")))
                for child in node.get("content") or []:
                    out.extend(_collect_nodes_with_title(child))
            elif isinstance(node, list):
                for item in node:
                    out.extend(_collect_nodes_with_title(item))
            return out

        with tempfile.TemporaryDirectory() as tmp:
            plugin = CloudAdultStrm()
            plugin.init_plugin({"enabled": True, "delete_dry_run": False})
            store = LtxUpgradeStore(Path(tmp) / "ltx.db")
            store.upsert(
                code="MIDA-111", zone_name="JP:JP", reason="censored",
                status="SUBMITTED", old_library_path="/tmp/MIDA-111.strm",
                submitted_at="2026-12-12 08:15:00", detail="在途",
            )
            store.upsert(
                code="SONE-500", zone_name="JP:JP", reason="old_crack",
                status="COMPLETED", old_library_path="/tmp/SONE-500.strm",
                completed_at="2026-12-12 09:20:00", detail="完成",
            )
            plugin._ltx_store = store

            # 8 unique JP moves on 2026-12-14 -> must truncate to 6 + "+2" with full tooltip;
            # 1 EN movie on 2026-12-13 -> must fall back to clean truncated EN stem!
            codes = ["PBD-533", "PPPE-461", "PRED-905", "MIKR-139", "JUR-390", "JUQ-066", "ABF-406", "IPZZ-997"]
            org_audit = [
                {
                    "time": f"2026-12-14 16:{10 + i:02d}:00",
                    "action": "MOVE_OK",
                    "zone": "JP:JP",
                    "src": f"/115open/云下载/9KG/JP/{c}.mp4",
                    "dest": f"/115open/media/9KG/9KG_input/JP/{c}-LTX.mp4",
                    "detail": "",
                }
                for i, c in enumerate(codes)
            ] + [
                {
                    "time": "2026-12-13 10:00:00",
                    "action": "MOVE_OK",
                    "zone": "EN:EN",
                    "src": "/115open/云下载/9KG/EN/EvilAngel.26.09.18.My.Fantasy.With.Rocco.Scene.02-C.mp4",
                    "dest": "/115open/media/9KG/9KG_input/EN/EvilAngel.26.09.18.My.Fantasy.With.Rocco.Scene.02-C.mp4",
                    "detail": "",
                }
            ]
            del_audit = [
                {
                    "time": "2026-12-14 02:24:14", "status": "DELETE_OK", "zone": "JP:JP",
                    "library_path": "/lib/JP/SGKI/SGKI-108 女优 2026/SGKI-108.strm",
                    "cloud_path": "/115open/media/9KG/9KG_input/JP/SGKI-108.mp4",
                    "cloud_size": 4 * (1024 ** 3),
                },
                {
                    "time": "2026-12-14 02:20:00", "status": "SKIP_INBOX_GONE", "zone": "JP:JP",
                    "library_path": "/lib/JP/SKIP/SKIP-999 女优/SKIP-999.strm",
                },
                {
                    "time": "2026-12-11 15:00:00", "status": "SKIP_NO_INDEX", "zone": "JP:JP",
                    "library_path": "/lib/JP/JUR/JUR-205 女优 2025/JUR-205-C.strm",
                },
            ]

            data_map = {
                "delete_audit": del_audit,
                "organize_audit": org_audit,
                "last_organize_summary": {"time": "2026-12-14 16:20:00", "dry_run": False, "moved": 9, "exists": 0},
                "last_ltx_summary": {"time": "2026-12-12 09:20:00", "dry_run": False},
            }
            plugin.get_data = lambda k: data_map.get(k)

            page = plugin.get_page()
            panels = page[0]["content"][0]["content"][0]["content"]

            # Panel 1 (Delete): Day 2026-12-14 prioritizes actual delete SGKI-108 over SKIP-999; Day 2026-12-11 falls back to JUR-205
            del_day0_header = _collect_nodes_with_title(panels[0]["content"][1]["content"][0]["content"][0]["content"][0])
            del_day0_texts = [t for t, _ in del_day0_header]
            self.assertIn("SGKI-108", del_day0_texts)
            self.assertNotIn("SKIP-999", " ".join(del_day0_texts))
            del_day1_texts = [t for t, _ in _collect_nodes_with_title(panels[0]["content"][1]["content"][0]["content"][1]["content"][0])]
            self.assertIn("JUR-205", del_day1_texts)

            # Panel 2 (Organize): Day 2026-12-14 truncates 8 -> 6 + "+2" with full list in title; Day 2026-12-13 shows clean EN stem
            org_day0_header = _collect_nodes_with_title(panels[1]["content"][1]["content"][0]["content"][0]["content"][0])
            preview_pairs = [(t, ttl) for t, ttl in org_day0_header if "+2" in t]
            self.assertEqual(len(preview_pairs), 1)
            self.assertEqual(preview_pairs[0][0], "PBD-533 · PPPE-461 · PRED-905 · MIKR-139 · JUR-390 · JUQ-066 +2")
            self.assertIn("ABF-406", preview_pairs[0][1])
            self.assertIn("IPZZ-997", preview_pairs[0][1])

            org_day1_texts = [t for t, _ in _collect_nodes_with_title(panels[1]["content"][1]["content"][0]["content"][1]["content"][0])]
            self.assertTrue(any(t.startswith("EvilAngel.26.09.18.M") and t.endswith("…") for t in org_day1_texts))

            # Panel 3 (LTX): Day 2026-12-12 header shows SONE-500 · MIDA-111
            ltx_day0_texts = [t for t, _ in _collect_nodes_with_title(panels[2]["content"][1]["content"][0]["content"][0]["content"][0])]
            self.assertIn("SONE-500 · MIDA-111", ltx_day0_texts)

    def test_v2111_actor_column_across_all_three_panels(self):
        from cloudadultstrm.inode_index import InodeIndex
        from cloudadultstrm.ltx_upgrader import LtxUpgradeStore

        def _collect_texts(node):
            out = []
            if isinstance(node, dict):
                if node.get("text"):
                    out.append(str(node["text"]))
                for child in node.get("content") or []:
                    out.extend(_collect_texts(child))
            elif isinstance(node, list):
                for item in node:
                    out.extend(_collect_texts(item))
            return out

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            in_jp = root / "in" / "JP"
            in_en = root / "in" / "EN"
            lib_jp = root / "lib" / "JP"
            lib_en = root / "lib" / "EN"
            in_jp.mkdir(parents=True)
            in_en.mkdir(parents=True)
            (lib_jp / "PBD" / "PBD-533 多人作品 2026").mkdir(parents=True)
            (lib_jp / "PRED" / "PRED-905 楪可怜 2026").mkdir(parents=True)
            (lib_en / "Blacked" / "Blacked.26.11.19 Frances Bentley").mkdir(parents=True)

            # Create hardlinked inbox <-> library files for InodeIndex lookup
            in_pbd = in_jp / "PBD-533-LTX.strm"
            in_pbd.write_text("http://192.168.1.100:18003/?pickcode=1&sha1=AAA/media/9KG/9KG_input/JP/PBD-533-LTX.mp4", encoding="utf-8")
            os.link(in_pbd, lib_jp / "PBD" / "PBD-533 多人作品 2026" / "PBD-533-LTX破解.strm")

            in_en_strm = in_en / "Blacked.26.11.19.Frances.Bentley.4k-C.strm"
            in_en_strm.write_text("http://192.168.1.100:18003/?pickcode=2&sha1=BBB/media/9KG/9KG_input/EN/Blacked.26.11.19.Frances.Bentley.4k-C.mp4", encoding="utf-8")
            os.link(in_en_strm, lib_en / "Blacked" / "Blacked.26.11.19 Frances Bentley" / "Blacked.26.11.19 辣妹-C.strm")

            # Disk brand-dir only (NOT yet in InodeIndex) -> resolves via O(1) disk lookup!
            (lib_jp / "PRED" / "PRED-905 楪可怜 2026" / "PRED-905-LTX破解.strm").write_text("x", encoding="utf-8")

            rules = [
                ZoneRule("/115open/云下载/9KG/JP", "/115open/media/9KG/9KG_input/JP", str(in_jp), str(lib_jp), "/115media/JP", "JP"),
                ZoneRule("/115open/云下载/9KG/EN", "/115open/media/9KG/9KG_input/EN", str(in_en), str(lib_en), "/115media/EN", "EN"),
            ]
            plugin = CloudAdultStrm()
            plugin.init_plugin({"enabled": True, "delete_dry_run": False})
            plugin._rules = rules
            idx = InodeIndex(root / "inode.db")
            idx.rebuild(rules)
            plugin._index = idx

            store = LtxUpgradeStore(root / "ltx.db")
            store.upsert(
                code="JUR-390", zone_name="JP:JP", reason="censored",
                status="COMPLETED", old_library_path="/资源下载/onestrm/media/9KG/JP/JUR/JUR-390 新妻ゆうか 2025/JUR-390.strm",
                completed_at="2026-12-14 15:36:14", detail="完成",
            )
            plugin._ltx_store = store

            # Unit tests on _extract_actors_from_library_path across JP, multi-actor JP, EN, CN, unknown
            self.assertEqual(
                plugin._extract_actors_from_library_path("/lib/JP/SGKI/SGKI-108 神木丽 2026/SGKI-108-LTX破解.strm", code="SGKI-108", zone="JP:JP"),
                "神木丽",
            )
            self.assertEqual(
                plugin._extract_actors_from_library_path("/lib/JP/JUR/JUR-205 めぐり（藤浦めぐ）,大槻响 2025/JUR-205-C.strm", code="JUR-205", zone="JP:JP"),
                "めぐり（藤浦めぐ）、大槻响",
            )
            self.assertEqual(
                plugin._extract_actors_from_library_path("/lib/EN/Blacked/Blacked.26.11.19 Frances Bentley/Blacked.26.11.19-C.strm", zone="EN:EN"),
                "Frances Bentley",
            )
            self.assertEqual(
                plugin._extract_actors_from_library_path("/lib/CN/CM/91CM-007 聂小倩,杜鹃 2021/91CM-007-U.strm", code="91CM-007", zone="CN:CN"),
                "聂小倩、杜鹃",
            )
            self.assertEqual(
                plugin._extract_actors_from_library_path("/lib/CN/CM/91CM-017 未知演员 2020/91CM-017-U.strm", code="91CM-017", zone="CN:CN"),
                "",
            )

            data_map = {
                "delete_audit": [
                    {
                        "time": "2026-12-14 02:24:14", "status": "DELETE_OK", "zone": "JP:JP",
                        "item_name": "SGKI-108 标题 2026",
                        "library_path": "/资源下载/onestrm/media/9KG/JP/SGKI/SGKI-108 神木丽 2026/SGKI-108-LTX破解.strm",
                        "cloud_path": "/115open/media/9KG/9KG_input/JP/SGKI-108-UC.mp4",
                        "cloud_size": 4 * (1024 ** 3),
                    },
                    {
                        "time": "2026-12-14 02:07:47", "status": "DELETE_OK", "zone": "EN:EN",
                        "library_path": "/资源下载/onestrm/media/9KG/EN/Blacked/Blacked.26.11.19 Frances Bentley/Blacked.26.11.19-C.strm",
                        "cloud_path": "/115open/media/9KG/9KG_input/EN/Blacked.26.11.19.Frances.Bentley.4k-C.mp4",
                        "cloud_size": 3 * (1024 ** 3),
                    },
                ],
                "organize_audit": [
                    {
                        "time": "2026-12-14 16:10:08", "action": "MOVE_OK", "zone": "JP:JP",
                        "src": "/115open/云下载/9KG/JP/PBD-533-LTX/PBD-533-LTX.mp4",
                        "dest": "/115open/media/9KG/9KG_input/JP/PBD-533-LTX.mp4",
                        "detail": "",
                    },
                    {
                        "time": "2026-12-14 16:10:11", "action": "MOVE_OK", "zone": "JP:JP",
                        "src": "/115open/云下载/9KG/JP/PRED-905-LTX/PRED-905-LTX.mp4",
                        "dest": "/115open/media/9KG/9KG_input/JP/PRED-905-LTX.mp4",
                        "detail": "",
                    },
                    {
                        "time": "2026-12-14 16:10:15", "action": "MOVE_OK", "zone": "EN:EN",
                        "src": "/115open/云下载/9KG/EN/Blacked.26.11.19.Frances.Bentley.4k-C.mp4",
                        "dest": "/115open/media/9KG/9KG_input/EN/Blacked.26.11.19.Frances.Bentley.4k-C.mp4",
                        "detail": "",
                    },
                    {
                        "time": "2026-12-14 15:32:17", "action": "MOVE_OK", "zone": "JP:JP",
                        "src": "/115open/云下载/9KG/JP/JUR-390-LTX/JUR-390-LTX.mp4",
                        "dest": "/115open/media/9KG/9KG_input/JP/JUR-390-LTX.mp4",
                        "detail": "",
                    },
                    {
                        "time": "2026-12-14 15:32:19", "action": "CLEAN_SUMMARY", "zone": "JP:JP",
                        "src": "/115open/云下载/9KG/JP/junk", "dest": "", "detail": "清杂 2 项",
                    },
                ],
                "last_organize_summary": {"time": "2026-12-14 16:10:18", "dry_run": False, "moved": 4, "exists": 0},
                "last_ltx_summary": {"time": "2026-12-14 15:36:14", "dry_run": False},
            }
            plugin.get_data = lambda k: data_map.get(k)

            page = plugin.get_page()
            panels = page[0]["content"][0]["content"][0]["content"]
            self.assertEqual(len(panels), 3)

            # All 3 tables include "演员" in thead
            for idx_p in range(3):
                tbl = panels[idx_p]["content"][1]["content"][0]["content"][0]["content"][1]["content"][0]
                headers = _collect_texts(tbl["content"][0])
                self.assertIn("演员", headers)

            # Panel 1 (Delete): JP 神木丽 + EN Frances Bentley
            del_tbody = panels[0]["content"][1]["content"][0]["content"][0]["content"][1]["content"][0]["content"][1]["content"]
            self.assertEqual(del_tbody[0]["content"][3]["text"], "神木丽")
            self.assertEqual(del_tbody[1]["content"][3]["text"], "Frances Bentley")

            # Panel 2 (Organize): PBD-533 (InodeIndex), PRED-905 (O(1) disk lookup), EN Blacked (InodeIndex by_cloud), JUR-390 (ltx_upgrades), CLEAN_SUMMARY ("-")
            org_tbody = panels[1]["content"][1]["content"][0]["content"][0]["content"][1]["content"][0]["content"][1]["content"]
            self.assertEqual(org_tbody[0]["content"][3]["text"], "多人作品")
            self.assertEqual(org_tbody[1]["content"][3]["text"], "楪可怜")
            self.assertEqual(org_tbody[2]["content"][3]["text"], "Frances Bentley")
            self.assertEqual(org_tbody[3]["content"][3]["text"], "新妻ゆうか")
            self.assertEqual(org_tbody[4]["content"][3]["text"], "-")

            # Panel 3 (LTX): JUR-390 -> 新妻ゆうか right after 番号
            ltx_tbody = panels[2]["content"][1]["content"][0]["content"][0]["content"][1]["content"][0]["content"][1]["content"]
            self.assertEqual(ltx_tbody[0]["content"][1]["text"], "JUR-390")
            self.assertEqual(ltx_tbody[0]["content"][2]["text"], "新妻ゆうか")

    def test_v2112_dynamic_ltx_discovery_equal_priority_and_go_pagination(self):
        from cloudadultstrm.avdb_client import AVdbClient

        # 1) Equal priority across ltx / ltxjav / x1080x LTX section, ordered by publish_date desc
        a_sht_sub = {"tid": 10, "website": "sehuatang", "section": "中文字幕", "title": "ABC-1 [LTX] 中字", "publish_date": "2025-01-01"}
        a_ltx_old = {"tid": 999, "website": "ltx", "section": "LTX破解", "title": "ABC-1", "publish_date": "2026-01-01"}
        a_ltxjav_new = {"tid": 100, "website": "ltxjav", "section": "LTXJAV", "title": "ABC-1", "publish_date": "2026-12-01"}
        a_x1080_mid = {"tid": 500, "website": "x1080x", "section": "LTX", "title": "ABC-1", "publish_date": "2026-06-01"}
        a_regular_kw = {"tid": 9999, "website": "sehuatang", "section": "亚洲无码", "title": "ABC-1 [LTX模型]", "publish_date": "2026-12-20"}
        self.assertEqual(AVdbClient._article_priority(a_ltx_old)[0], 2)
        self.assertEqual(AVdbClient._article_priority(a_ltxjav_new)[0], 2)
        self.assertEqual(AVdbClient._article_priority(a_x1080_mid)[0], 2)
        ordered = sorted(
            [a_regular_kw, a_ltx_old, a_x1080_mid, a_ltxjav_new, a_sht_sub],
            key=AVdbClient._article_priority,
            reverse=True,
        )
        self.assertEqual([x["website"] for x in ordered], ["sehuatang", "ltxjav", "x1080x", "ltx", "sehuatang"])
        self.assertEqual(ordered[0]["section"], "中文字幕")
        self.assertEqual(ordered[-1]["section"], "亚洲无码")

        # 2) Dynamic discovery picks up ltx / ltxjav / future ltx4k + x1080x/LTX + future sehuatang/LTX模型, ignores removed sites
        calls = []
        client = AVdbClient("http://avdb.local", token="tok")

        def fake_req(method, path, body=None, params=None, retry_auth=True):
            calls.append((method, path, body))
            if path == "/api/v1/articles/categories":
                return {
                    "code": 0,
                    "data": [
                        {"website": "ltx", "name": "LTX破解", "count": 1},
                        {"website": "ltxjav", "name": "LTXJAV", "count": 2},
                        {"website": "ltx4k", "name": "超清", "count": 1},
                        {"website": "x1080x", "name": "LTX", "count": 1},
                        {"website": "sehuatang", "name": "LTX模型", "count": 1},
                        {"website": "sehuatang", "name": "亚洲有码", "count": 100},
                    ],
                }
            if path == "/api/v1/articles/search":
                page = body.get("page", 1)
                if body.get("number") == "ABF-408":
                    return {
                        "code": 0,
                        "data": {
                            "total": 2,
                            "hasMore": False,
                            "items": [
                                {"tid": 11, "website": "sehuatang", "section": "亚洲有码", "number": "ABF-408", "title": "ABF-408 普通版", "publish_date": "2026-12-10"},
                                {"tid": 12, "website": "ltxjav", "section": "LTXJAV", "number": "ABF-408", "title": "ABF-408 无LTX字样", "publish_date": "2026-12-12"},
                            ],
                        },
                    }
                if body.get("website") == "ltxjav":
                    if page == 1:
                        return {
                            "code": 0,
                            "data": {
                                "total": 2,
                                "hasMore": True,
                                "items": [{"tid": 101, "website": "ltxjav", "section": "LTXJAV", "number": "ABF-408", "title": "无LTX字样标题1", "publish_date": "2026-12-10"}],
                            },
                        }
                    return {
                        "code": 0,
                        "data": {
                            "total": 2,
                            "hasMore": False,
                            "items": [{"tid": 102, "website": "ltxjav", "section": "LTXJAV", "number": "SONE-804", "title": "无LTX字样标题2", "publish_date": "2026-12-11"}],
                        },
                    }
                if body.get("website") == "ltx4k":
                    return {"code": 0, "data": {"total": 1, "hasMore": False, "items": [{"tid": 201, "website": "ltx4k", "section": "超清", "number": "MIDA-999", "title": "新分类", "publish_date": "2026-12-19"}]}}
                if body.get("website") == "sehuatang" and body.get("section") == "LTX模型":
                    return {"code": 0, "data": {"total": 1, "hasMore": False, "items": [{"tid": 301, "website": "sehuatang", "section": "LTX模型", "number": "SSIS-555", "title": "新版块无关键词", "publish_date": "2026-12-20"}]}}
                if body.get("keyword") == "LTX":
                    return {"code": 0, "data": {"total": 1, "hasMore": False, "items": [{"tid": 401, "website": "sehuatang", "section": "亚洲无码", "number": "IPZZ-777", "title": "普通标题", "resource_tags": '["LTX"]', "publish_date": "2026-12-18"}]}}
                return {"code": 0, "data": {"total": 0, "hasMore": False, "items": []}}
            if path == "/api/v1/download-log/search":
                if body.get("website") == "ltxjav":
                    return {"code": 0, "data": {"total": 1, "hasMore": False, "items": [{"number": "SNOS-237", "website": "ltxjav", "section": "LTXJAV", "title": "SNOS-237 [4K] 无LTX字样", "status": "submitted"}]}}
                if body.get("website") == "sehuatang" and body.get("section") == "LTX模型":
                    return {"code": 0, "data": {"total": 1, "hasMore": False, "items": [{"number": "SSIS-555", "website": "sehuatang", "section": "LTX模型", "title": "新版块历史", "status": "submitted"}]}}
                return {"code": 0, "data": {"total": 0, "hasMore": False, "items": []}}
            return {"code": 0, "data": {"items": []}}

        client._request_json = fake_req
        websites, sections = client.discover_ltx_sources()
        self.assertEqual(websites, ["ltx", "ltxjav", "ltx4k"])
        self.assertEqual(sections, [("x1080x", "LTX"), ("sehuatang", "LTX模型")])

        arts = client.list_ltx_articles(page_size=1)
        self.assertTrue({"ABF-408", "SONE-804", "MIDA-999", "SSIS-555", "IPZZ-777"}.issubset(set(arts.keys())))

        dl = client.list_ltx_downloaded_numbers()
        self.assertEqual(dl, {"SNOS-237", "SSIS-555"})

        hits = client.search_ltx_by_number("ABF-408")
        self.assertEqual([h["tid"] for h in hits], [12])

        # 3) Fallback when /api/v1/articles/categories fails
        def failing_cats(method, path, body=None, params=None, retry_auth=True):
            if path == "/api/v1/articles/categories":
                raise RuntimeError("501 not implemented")
            return {"code": 0, "data": {"total": 0, "hasMore": False, "items": []}}

        client._request_json = failing_cats
        fb_w, fb_s = client.discover_ltx_sources()
        self.assertEqual(fb_w, ["ltx", "ltxjav"])
        self.assertEqual(fb_s, [])

    def test_deleter_mass_wash_bypasses_breaker_and_dedups_alert(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inbox_dir = root / "inbox"
            lib_dir = root / "lib"
            inbox_dir.mkdir()
            lib_dir.mkdir()
            rule = ZoneRule(
                "/115open/dl/JP",
                "/115open/box/JP",
                str(inbox_dir),
                str(lib_dir),
                "/115media/JP",
                "JP",
            )
            idx = InodeIndex(root / "idx.db")
            handoffs = []
            notifies = []
            audits = []
            active_codes = {"ACT-001", "ACT-002", "ACT-003"}

            # Create recycle marker for recycle-wash items
            recycle_dir = lib_dir / ".ngi-wash-recycle" / "batch-1"
            recycle_dir.mkdir(parents=True)
            for i in range(1, 5):
                (recycle_dir / f"REC-00{i}.strm").write_text("old", encoding="utf-8")

            # Create sibling LTX strms for sibling-wash items
            for i in range(1, 4):
                d = lib_dir / "SIB" / f"SIB-00{i} Actor 2025"
                d.mkdir(parents=True)
                (d / f"SIB-00{i}-LTX破解.strm").write_text("new", encoding="utf-8")

            deleter = SafeCloudDeleter(
                rules=[rule],
                index=idx,
                dav=FakeDAV({}),
                dry_run=False,
                cooldown_seconds=0,
                wash_guard_seconds=300,
                breaker_window_seconds=60,
                breaker_max_events=2,
                audit_fn=lambda r: audits.append(r),
                notify_fn=lambda t, b, blocks=None: notifies.append((t, b)),
                on_wash_detected=lambda r, p, s: (handoffs.append(p.name) or True),
                is_active_wash_fn=lambda r, p: any(c.lower() in p.name.lower() for c in active_codes),
            )

            # 10 rapid wash events (3 sibling + 4 recycle + 3 active) must NOT trip breaker
            wash_paths = (
                [f"/115media/JP/SIB/SIB-00{i} Actor 2025/SIB-00{i}.strm" for i in range(1, 4)]
                + [f"/115media/JP/REC/REC-00{i} Actor 2025/REC-00{i}.strm" for i in range(1, 5)]
                + [f"/115media/JP/ACT/ACT-00{i} Actor 2025/ACT-00{i}.strm" for i in range(1, 4)]
            )
            results = [deleter.handle_delete_event(p, async_run=False) for p in wash_paths]
            self.assertEqual(len(results), 10)
            self.assertTrue(all(r["status"] == "HANDED_OFF_TO_LTX" for r in results))
            self.assertEqual(len(handoffs), 10)
            self.assertEqual(len(notifies), 0)
            self.assertEqual(sum(1 for a in audits if a["status"] == "CIRCUIT_BREAKER"), 0)

            # 5 rapid non-wash deletes with breaker_max_events=2: first 2 pass, next 3 trip breaker, ONLY 1 notify
            real_paths = [f"/115media/JP/REAL/REAL-00{i} Actor 2025/REAL-00{i}.strm" for i in range(1, 6)]
            real_results = [deleter.handle_delete_event(p, async_run=False) for p in real_paths]
            self.assertEqual(real_results[0]["status"], "SKIP_NO_INDEX")
            self.assertEqual(real_results[1]["status"], "SKIP_NO_INDEX")
            self.assertEqual(real_results[2]["status"], "CIRCUIT_BREAKER")
            self.assertEqual(real_results[3]["status"], "CIRCUIT_BREAKER")
            self.assertEqual(real_results[4]["status"], "CIRCUIT_BREAKER")
            self.assertEqual(len(notifies), 1)
            self.assertIn("非洗版删片事件", notifies[0][1])

            # Active wash fallback status when on_wash_detected returns False
            deleter_no_handoff = SafeCloudDeleter(
                rules=[rule],
                index=idx,
                dav=FakeDAV({}),
                dry_run=False,
                cooldown_seconds=0,
                wash_guard_seconds=300,
                breaker_window_seconds=60,
                breaker_max_events=2,
                on_wash_detected=lambda r, p, s: False,
                is_active_wash_fn=lambda r, p: "ACT-001" in p.name,
            )
            r_act = deleter_no_handoff.handle_delete_event("/115media/JP/ACT/ACT-001 Actor 2025/ACT-001.strm", async_run=False)
            self.assertEqual(r_act["status"], "SKIP_WASH_ACTIVE")

    def test_v2114_ltx_dashboard_separates_candidates_and_no_80_truncation(self):
        from cloudadultstrm.ltx_upgrader import LtxUpgradeStore

        def _collect_texts(node):
            out = []
            if isinstance(node, dict):
                if node.get("text"):
                    out.append(str(node["text"]))
                for child in node.get("content") or []:
                    out.extend(_collect_texts(child))
            elif isinstance(node, list):
                for item in node:
                    out.extend(_collect_texts(item))
            return out

        with tempfile.TemporaryDirectory() as tmp:
            plugin = CloudAdultStrm()
            plugin.init_plugin({"enabled": True, "delete_dry_run": False})
            store = LtxUpgradeStore(Path(tmp) / "ltx.db")
            # 95 COMPLETED on 2026-12-21
            for i in range(1, 96):
                store.upsert(
                    code=f"AAA-{i:03d}", zone_name="JP:JP", reason="censored",
                    status="COMPLETED", old_library_path=f"/tmp/AAA-{i:03d}.strm",
                    completed_at=f"2026-12-21 18:{i % 60:02d}:00", detail="新版已入库",
                )
            # 3 COMPLETED on 2026-12-18
            for i in range(1, 4):
                store.upsert(
                    code=f"BBB-{i:03d}", zone_name="JP:JP", reason="old_crack",
                    status="COMPLETED", old_library_path=f"/tmp/BBB-{i:03d}.strm",
                    completed_at=f"2026-12-18 15:{i:02d}:00", detail="老破解已替换",
                )
            # 109 CANDIDATE rows (no completed_at / submitted_at)
            for i in range(1, 110):
                store.upsert(
                    code=f"CCC-{i:03d}", zone_name="JP:JP", reason="censored",
                    status="CANDIDATE", old_library_path=f"/tmp/CCC-{i:03d}.strm",
                    detail="待推送",
                )
            plugin._ltx_store = store
            plugin.get_data = lambda k: {"time": "2026-12-21 18:06:00", "dry_run": False} if k == "last_ltx_summary" else None

            page = plugin.get_page()
            panels = page[0]["content"][0]["content"][0]["content"]
            self.assertEqual(len(panels), 1)
            ltx_panel = panels[0]

            outer_texts = _collect_texts(ltx_panel["content"][0])
            self.assertIn("LTX 破解洗版", outer_texts)
            self.assertIn("已完成 98", outer_texts)
            self.assertIn("待推 109", outer_texts)

            inner_panels = ltx_panel["content"][1]["content"][0]["content"]
            headers = [_collect_texts(p["content"][0])[0] for p in inner_panels]
            self.assertEqual(headers, ["待推队列", "2026-12-21", "2026-12-18"])

            cand_title_texts = _collect_texts(inner_panels[0]["content"][0])
            self.assertIn("待推 109", cand_title_texts)

            day21_title_texts = _collect_texts(inner_panels[1]["content"][0])
            self.assertIn("已完成 95", day21_title_texts)
            self.assertFalse(any("待推" in t for t in day21_title_texts))

            day18_title_texts = _collect_texts(inner_panels[2]["content"][0])
            self.assertIn("已完成 3", day18_title_texts)

            # Should NOT show "仅展示最近..." footer since only 2 real day groups <= MAX_DAILY_GROUPS
            panel_body_texts = [
                c.get("text", "") for c in ltx_panel["content"][1]["content"] if isinstance(c, dict)
            ]
            self.assertFalse(any("仅展示最近" in t for t in panel_body_texts))


if __name__ == "__main__":
    unittest.main()
