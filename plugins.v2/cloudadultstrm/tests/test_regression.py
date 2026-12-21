"""Regression tests proving existing modules keep working after the v2.2.0 addition."""
from __future__ import annotations

import os
import shutil
import tempfile
import unittest
from pathlib import Path

from support import MockDAV, ensure_namespace_package

ensure_namespace_package("cloudadultstrm")

from cloudadultstrm import sanitizer  # noqa: E402
from cloudadultstrm.deleter import SafeCloudDeleter  # noqa: E402
from cloudadultstrm.inode_index import InodeIndex  # noqa: E402
from cloudadultstrm.ltx_upgrader import (  # noqa: E402
    classify_movie_version,
    parse_cutoff_epoch,
    parse_csv_tokens,
)
from cloudadultstrm.models import ZoneRule, build_zone_rules_from_config, parse_zone_rules  # noqa: E402
from cloudadultstrm.organizer import CloudOrganizer  # noqa: E402
from cloudadultstrm.webdav import WebDAVClient  # noqa: E402

MB = 1024 * 1024


class WebDAVCompatibilityTests(unittest.TestCase):
    def test_propfind_parses_mtime_and_etag_alongside_old_fields(self):
        xml = (
            b'<?xml version="1.0" encoding="utf-8"?>'
            b'<d:multistatus xmlns:d="DAV:">'
            b"<d:response><d:href>/dav/115open/a.mp4</d:href>"
            b"<d:propstat><d:prop><d:resourcetype/>"
            b"<d:getcontentlength>12345</d:getcontentlength>"
            b"<d:getlastmodified>Mon, 21 Dec 2026 10:00:00 GMT</d:getlastmodified>"
            b'<d:getetag>"abc123"</d:getetag>'
            b"</d:prop></d:propstat></d:response></d:multistatus>"
        )

        class DAV(WebDAVClient):
            def request(self, method, path, data=None, headers=None, timeout=None):
                return 207, xml

        dav = DAV("http://host/dav")
        rows = dav.propfind("/115open", "1")
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["path"], "/115open/a.mp4")
        self.assertEqual(row["size"], 12345)
        self.assertFalse(row["is_dir"])
        self.assertEqual(row["etag"], "abc123")
        self.assertGreater(row["mtime"], 0)

    def test_delete_file_refuses_directory(self):
        class DAV(WebDAVClient):
            def stat(self, path):
                return {"path": path, "name": "dir", "is_dir": True, "size": 0}

        with self.assertRaises(Exception):
            DAV("http://host/dav").delete_file("/115open/dir")

    def test_delete_empty_dir_outside_root_refused(self):
        with self.assertRaises(Exception):
            WebDAVClient("http://host/dav").delete_empty_dir("/115open/media/x", allowed_root="/115open/other")


class SanitizerAndModelsTests(unittest.TestCase):
    def test_parse_and_clean_unchanged(self):
        self.assertEqual(sanitizer.parse_code("ABC-123-LTX.mp4", "JP"), "ABC-123")
        self.assertEqual(sanitizer.parse_code("FC2-PPV-1234567.mp4", "JP"), "FC2-PPV-1234567")
        self.assertIsNone(sanitizer.parse_code("ABC-123.mp4", "EN"))
        self.assertEqual(
            sanitizer.clean_code_filename("ABC-123-UC.mp4", "ABC-123"), "ABC-123-UC.mp4"
        )
        self.assertTrue(
            sanitizer.is_junk_file("最新地址_直播.mp4", ".mp4", 1 * MB, None, region="JP", small_ad_mb=40)
        )
        self.assertFalse(
            sanitizer.is_junk_file("最新地址_直播.mp4", ".mp4", 300 * MB, None, region="JP", small_ad_mb=40)
        )

    def test_build_zone_rules_from_config(self):
        rules = build_zone_rules_from_config(
            {
                "cloud_staging_root": "/115open/云下载/adult",
                "cloud_inbox_root": "/115open/media/adult/inbox",
                "local_inbox_root": "/strm/adult/inbox",
                "local_library_root": "/media/adult",
                "zones": ["JP", "EN"],
            }
        )
        self.assertEqual(len(rules), 2)
        self.assertEqual(rules[0].region, "JP")
        self.assertEqual(rules[1].local_library, "/media/adult/EN")
        legacy = parse_zone_rules("/s|/i|/li|/ll||JP")
        self.assertEqual(legacy[0].name, "JP:ll")

    def test_ltx_helpers_unchanged(self):
        self.assertEqual(parse_csv_tokens("LTX，LTX破解"), ["LTX", "LTX破解"])
        self.assertIsNotNone(parse_cutoff_epoch("2026-11-03"))
        self.assertIsNone(parse_cutoff_epoch(""))
        self.assertEqual(classify_movie_version("ABC-123-LTX.mp4", ["LTX"], ["-UC"]), "ltx")
        self.assertEqual(classify_movie_version("ABC-123-UC.mp4", ["LTX"], ["-UC"]), "old_crack")
        self.assertEqual(classify_movie_version("ABC-123.mp4", ["LTX"], ["-UC"]), "censored")


class OrganizerAndDeleterRegressionTests(unittest.TestCase):
    def test_organizer_dry_run_and_move(self):
        dav = MockDAV()
        dav.add_file("/115open/staging/ABC-123-UC.mp4", 500 * MB)
        dav.add_file("/115open/staging/垃圾广告.mp4", 1 * MB)
        dav.add_file("/115open/staging/sub/XYZ-999.mp4", 400 * MB)
        rule = ZoneRule(
            cloud_staging="/115open/staging",
            cloud_inbox="/115open/inbox",
            local_inbox="/tmp/li",
            local_library="/tmp/ll",
            media_server_prefix="/tmp/ll",
            region="JP",
        )
        org = CloudOrganizer(dav, small_ad_mb=40)
        stats = org.run_zone(rule, dry_run=True)
        self.assertEqual(stats.moved, 2)
        self.assertEqual(stats.deleted, 1)
        self.assertEqual(stats.cleaned_dirs, 0)  # dry run: files not really moved, dirs stay non-empty
        self.assertEqual(dav.move_calls, [])  # dry run: no real move
        stats2 = org.run_zone(rule, dry_run=False)
        self.assertEqual(stats2.cleaned_dirs, 1)
        self.assertIn("/115open/inbox/ABC-123-UC.mp4", dav.fs)
        self.assertIn("/115open/inbox/XYZ-999.mp4", dav.fs)
        self.assertNotIn("/115open/staging/垃圾广告.mp4", dav.fs)

    def test_deleter_skips_unindexed_file(self):
        tmp_lib = tempfile.mkdtemp(prefix="lid-")
        try:
            tmp_posix = tmp_lib.replace("\\", "/")
            rule = ZoneRule(
                cloud_staging="/115open/staging", cloud_inbox="/115open/inbox",
                local_inbox=tmp_posix, local_library=tmp_posix,
                media_server_prefix=tmp_posix, region="JP",
            )
            index = InodeIndex(Path(tmp_lib) / "idx.db")
            dav = MockDAV()
            dav.add_file("/115open/inbox/ABC-123.mp4", 500 * MB)
            delr = SafeCloudDeleter(rules=[rule], index=index, dav=dav, dry_run=False, cooldown_seconds=0)
            gone = str(Path(tmp_lib) / "ABC-123.mp4.strm")
            rec = delr.handle_delete_event(gone, item_name="ABC-123", async_run=False)
            self.assertEqual(rec["status"], "SKIP_NO_INDEX")
            self.assertIn("/115open/inbox/ABC-123.mp4", dav.fs)
        finally:
            shutil.rmtree(tmp_lib, ignore_errors=True)

    def test_inode_index_rebuild_with_hardlink(self):
        if os.name == "nt":
            self.skipTest("Windows st_ino can exceed SQLite INTEGER range (existing inode_index limitation)")
        root = Path(tempfile.mkdtemp(prefix="ino-"))
        try:
            lib = root / "lib"
            inbox = root / "inbox"
            lib.mkdir()
            inbox.mkdir()
            src = inbox / "ABC-123.mp4.strm"
            src.write_text("/115open/inbox/ABC-123.mp4\n", encoding="utf-8")
            dst = lib / "ABC-123-LTX.mp4.strm"
            try:
                os.link(src, dst)
            except OSError:
                self.skipTest("hardlinks unsupported on this filesystem")
            rule = ZoneRule(
                cloud_staging="/s", cloud_inbox="/115open/inbox",
                local_inbox=str(inbox), local_library=str(lib),
                media_server_prefix=str(lib), region="JP",
            )
            idx = InodeIndex(root / "idx.db")
            summary = idx.rebuild([rule])
            self.assertEqual(summary[rule.name]["indexed_links"], 1)
            entry = idx.lookup_by_library_path(str(dst))
            self.assertEqual(entry["cloud_path"], "/115open/inbox/ABC-123.mp4")
        finally:
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
