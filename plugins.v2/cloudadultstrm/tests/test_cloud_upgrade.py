"""Unit + mock-integration tests for the independent 115 cloud upgrade module."""
from __future__ import annotations

import json
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from support import MockAVdb, MockDAV, ensure_namespace_package

ensure_namespace_package("cloudadultstrm")

from cloudadultstrm import cloud_upgrade as cu  # noqa: E402
from cloudadultstrm.sanitizer import parse_code  # noqa: E402
from cloudadultstrm.webdav import WebDAVClient  # noqa: E402

TARGET = "/115open/云下载/电视剧/日本-1080"
TEMP = "/115open/云下载/云端洗版临时目录"
BACKUP = "/115open/云下载/云端洗版备份"
MB = 1024 * 1024


class PathPolicyTests(unittest.TestCase):
    def test_normalize_chinese_space_and_duplicates(self):
        self.assertEqual(cu.normalize_cloud_path("/115open/云 下载//电视剧/日本-1080/"),
                         "/115open/云 下载/电视剧/日本-1080")
        self.assertEqual(cu.normalize_cloud_path("\\115open\\a b\\c"), "/115open/a b/c")

    def test_normalize_rejects_traversal_nul_and_drive(self):
        for bad in ("/115open/../etc", "..", "/a/./../b", "C:\\115open\\x", "/a\x00b", "/a/\x01b", "   "):
            with self.assertRaises(cu.CloudPathPolicyError):
                cu.normalize_cloud_path(bad)

    def test_roots_validation(self):
        ok = cu.validate_cloud_upgrade_roots(TARGET, TEMP, BACKUP)
        self.assertEqual(ok["target"], TARGET)
        self.assertEqual(ok["temp"], TEMP)
        self.assertEqual(ok["backup"], BACKUP)

        bad_sets = [
            ("/", TEMP, BACKUP),
            ("/115open", TEMP, BACKUP),
            (TARGET, TARGET, BACKUP),
            (TARGET, TEMP, TEMP),
            (TARGET, TEMP, TEMP + "/sub"),
            (TARGET, BACKUP, BACKUP + "/b"),
            ("/115open/云下载", TEMP, BACKUP),  # target is ancestor of temp
            (TARGET, TEMP, "/115open/云下载/电视剧/日本-1080/backup"),  # backup inside target
        ]
        for t, tm, b in bad_sets:
            with self.subTest(target=t, temp=tm, backup=b):
                with self.assertRaises(cu.CloudPathPolicyError):
                    cu.validate_cloud_upgrade_roots(t, tm, b)

    def test_strict_descendant_and_within(self):
        self.assertTrue(cu.is_strict_descendant(TARGET + "/a/b.mp4", TARGET))
        self.assertFalse(cu.is_strict_descendant(TARGET, TARGET))
        self.assertFalse(cu.is_strict_descendant(TARGET + "2/b.mp4", TARGET))
        self.assertTrue(cu.is_within(TARGET, TARGET))

    def test_backup_path_preserves_relative_parent(self):
        orig = TARGET + "/演员名/子目录/ABC-123.mp4"
        self.assertEqual(cu.build_backup_path(orig, TARGET, BACKUP),
                         BACKUP + "/演员名/子目录/ABC-123.mp4")
        with self.assertRaises(cu.CloudPathPolicyError):
            cu.build_backup_path("/other/ABC-123.mp4", TARGET, BACKUP)

    def test_webdav_url_encoding_chinese_and_spaces(self):
        dav = WebDAVClient("http://127.0.0.1:19798/dav")
        url = dav.build_url(TARGET + "/a b 中文.mp4")
        self.assertIn("%E4%B8%AD%E6%96%87", url)
        self.assertIn("a%20b", url)
        self.assertTrue(url.startswith("http://127.0.0.1:19798/dav/115open/"))


class VersionParsingTests(unittest.TestCase):
    def test_classify(self):
        kw_t = ["LTX", "LTX破解"]
        kw_old = ["-U", "-UC", "-URC", "破解", "无码", "UNCENSORED", "LEAK"]
        self.assertEqual(cu.classify_cloud_version("ABC-123-LTX.mp4", kw_t, kw_old), "target")
        self.assertEqual(cu.classify_cloud_version("ABC-123.LTX破解.mp4", kw_t, kw_old), "target")
        self.assertEqual(cu.classify_cloud_version("ABC-123-UC.mp4", kw_t, kw_old), "old_crack")
        self.assertEqual(cu.classify_cloud_version("ABC-123-无码破解.mp4", kw_t, kw_old), "old_crack")
        self.assertEqual(cu.classify_cloud_version("ABC-123.mp4", kw_t, kw_old), "censored")
        # Word-boundary protection for '-U' style tokens
        self.assertEqual(cu.classify_cloud_version("ABC-123-UHD.mp4", kw_t, kw_old), "censored")
        self.assertEqual(cu.classify_cloud_version("ABC-123-UNCUT.mp4", kw_t, kw_old), "censored")

    def test_multipart_and_derive_code(self):
        self.assertTrue(cu.is_multipart_name("ABC-123-CD1.mp4"))
        self.assertTrue(cu.is_multipart_name("ABC-123.part2.mp4"))
        self.assertFalse(cu.is_multipart_name("ABC-123-LTX.mp4"))
        self.assertEqual(cu.derive_media_code("ABC-123.mp4", [], "JP"), "ABC-123")
        self.assertEqual(cu.derive_media_code("random title.mp4", ["ABC-124 演员"], "JP"), "ABC-124")
        self.assertIsNone(cu.derive_media_code("random title.mp4", ["随便的目录"], "JP"))
        self.assertEqual(parse_code("abc_123.mp4", "JP"), "ABC-123")


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="cu-store-")
        self.store = cu.CloudUpgradeStore(Path(self.tmp) / "cloud_upgrade.db")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_init_upsert_dedup_and_update(self):
        item = {
            "media_key": "ABC-123", "target_root": TARGET, "orig_path": TARGET + "/ABC-123.mp4",
            "orig_parent": TARGET, "orig_name": "ABC-123.mp4", "orig_size": 100,
            "orig_version": "censored", "status": "PENDING",
        }
        r1 = self.store.upsert_scan_task(item)
        r2 = self.store.upsert_scan_task({**item, "orig_size": 200, "status": "READY"})
        self.assertEqual(r1["id"], r2["id"])
        self.assertEqual(len(self.store.list_tasks()), 1)
        self.assertEqual(self.store.get_task(r1["id"])["orig_size"], 200)
        self.assertEqual(self.store.get_task(r1["id"])["status"], "READY")
        self.store.update_task(r1["id"], status="COMPLETED")
        # COMPLETED rows are never re-opened by a later scan
        self.assertIsNone(self.store.upsert_scan_task({**item, "status": "PENDING"}))
        self.assertEqual(self.store.get_task(r1["id"])["status"], "COMPLETED")

    def test_pause_and_schema_meta(self):
        self.assertFalse(self.store.is_paused())
        self.store.set_paused(True)
        self.assertTrue(self.store.is_paused())
        self.store.set_paused(False)
        self.assertFalse(self.store.is_paused())
        self.assertEqual(self.store.get_meta("schema_version"), str(cu.SCHEMA_VERSION))
        self.assertEqual(self.store.counts_by_status(), {})

    def test_schema_v1_database_migrates_to_v2(self):
        db = Path(self.tmp) / "v1.db"
        con = sqlite3.connect(str(db))
        con.execute(
            """CREATE TABLE cu_tasks (
                id INTEGER PRIMARY KEY AUTOINCREMENT, media_key TEXT NOT NULL DEFAULT '',
                target_root TEXT NOT NULL, orig_path TEXT NOT NULL,
                orig_parent TEXT NOT NULL DEFAULT '', orig_name TEXT NOT NULL DEFAULT '',
                orig_size INTEGER NOT NULL DEFAULT 0, orig_mtime REAL NOT NULL DEFAULT 0,
                orig_etag TEXT NOT NULL DEFAULT '', orig_version TEXT NOT NULL DEFAULT '',
                candidate_path TEXT NOT NULL DEFAULT '', candidate_size INTEGER NOT NULL DEFAULT 0,
                candidate_name TEXT NOT NULL DEFAULT '', backup_path TEXT NOT NULL DEFAULT '',
                new_path TEXT NOT NULL DEFAULT '', status TEXT NOT NULL,
                step TEXT NOT NULL DEFAULT '', skip_reason TEXT NOT NULL DEFAULT '',
                detail TEXT NOT NULL DEFAULT '', attempts INTEGER NOT NULL DEFAULT 0,
                submitted_tid INTEGER NOT NULL DEFAULT 0, created_at REAL NOT NULL,
                updated_at REAL NOT NULL, UNIQUE(target_root, orig_path))"""
        )
        con.execute("CREATE TABLE cu_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL DEFAULT '')")
        con.execute("INSERT INTO cu_meta(key,value) VALUES('schema_version','1')")
        con.commit()
        con.close()
        migrated = cu.CloudUpgradeStore(db)
        self.assertEqual(migrated.get_meta("schema_version"), "2")
        con = sqlite3.connect(str(db))
        cols = {r[1] for r in con.execute("PRAGMA table_info(cu_tasks)")}
        con.close()
        for col in ("expected_size", "subtitle_plan", "subtitle_status", "subtitle_detail"):
            self.assertIn(col, cols)


class CloudUpgraderCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="cu-test-")
        self.dav = MockDAV()
        self.dav.add_dir(TARGET)
        self.dav.add_dir(TEMP)
        self.dav.add_dir(BACKUP)
        self.store = cu.CloudUpgradeStore(Path(self.tmp) / "cloud_upgrade.db")
        self.logs: list = []

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def make(self, **kw) -> cu.CloudUpgrader:
        params = dict(
            dav=self.dav,
            store=self.store,
            target_root=TARGET,
            temp_root=TEMP,
            backup_root=BACKUP,
            region="JP",
            dry_run=False,
            require_manual_confirm=False,
            max_per_run=5,
            request_interval=0.0,
            breaker_threshold=3,
            logger_fn=self.logs.append,
        )
        params.update(kw)
        return cu.CloudUpgrader(**params)


class ScanTests(CloudUpgraderCase):
    def test_normal_scan_plan_and_preserve_parent(self):
        old = TARGET + "/演员A/ABC-123.mp4"
        cand = TEMP + "/download/ABC-123-LTX.mp4"
        self.dav.add_file(old, 500 * MB)
        self.dav.add_file(cand, 600 * MB)
        rep = self.make(require_manual_confirm=True).scan()
        self.assertEqual(rep.video_files, 1)
        self.assertEqual(rep.ready, 1)
        self.assertEqual(rep.candidates_found, 1)
        rows = self.store.list_tasks()
        row = rows[0]
        self.assertEqual(row["status"], "READY")
        self.assertEqual(row["media_key"], "ABC-123")
        self.assertEqual(row["candidate_path"], cand)
        self.assertEqual(row["backup_path"], BACKUP + "/演员A/ABC-123.mp4")
        self.assertEqual(row["new_path"], TARGET + "/演员A/ABC-123-LTX.mp4")
        self.assertEqual(row["orig_version"], "censored")

        # Auto-confirm mode goes straight to CONFIRMED
        rep2 = self.make(require_manual_confirm=False).scan()
        self.assertEqual(rep2.ready, 1)
        self.assertEqual(self.store.list_tasks()[0]["status"], "CONFIRMED")

    def test_up_to_date_and_no_candidate_pending(self):
        self.dav.add_file(TARGET + "/ABC-123-LTX.mp4", 900 * MB)
        self.dav.add_file(TARGET + "/XYZ-999.mp4", 500 * MB)
        rep = self.make().scan()
        self.assertEqual(rep.up_to_date, 1)
        self.assertEqual(rep.pending, 1)
        by = {r["orig_name"]: r for r in self.store.list_tasks()}
        self.assertEqual(by["ABC-123-LTX.mp4"]["status"], "UP_TO_DATE")
        self.assertEqual(by["XYZ-999.mp4"]["status"], "PENDING")

    def test_candidate_not_ready_only_old_version_in_temp(self):
        self.dav.add_file(TARGET + "/ABC-123.mp4", 500 * MB)
        self.dav.add_file(TEMP + "/ABC-123-UC.mp4", 500 * MB)  # old crack in temp: not a target candidate
        rep = self.make().scan()
        self.assertEqual(rep.pending, 1)
        self.assertEqual(rep.ready, 0)

    def test_multiple_candidates_and_target_conflicts_review(self):
        self.dav.add_file(TARGET + "/ABC-123.mp4", 500 * MB)
        self.dav.add_file(TEMP + "/a/ABC-123-LTX.mp4", 500 * MB)
        self.dav.add_file(TEMP + "/b/ABC-123-LTX.mp4", 501 * MB)
        rep = self.make().scan()
        self.assertEqual(rep.needs_review, 1)
        self.assertIn("候选", self.store.list_tasks()[0]["skip_reason"])

        # Destination name conflict in original parent
        self.dav.fs.pop(TEMP + "/b/ABC-123-LTX.mp4")
        self.dav.add_file(TARGET + "/ABC-123-LTX.mp4", 1)  # also creates same-code target conflict!
        rep2 = self.make().scan()
        self.assertGreaterEqual(rep2.needs_review, 1)

    def test_duplicate_code_in_target_review(self):
        self.dav.add_file(TARGET + "/ABC-124.mp4", 500 * MB)
        self.dav.add_file(TARGET + "/other/ABC-124-UC.mp4", 500 * MB)
        rep = self.make().scan()
        self.assertEqual(rep.needs_review, 2)
        for r in self.store.list_tasks():
            self.assertEqual(r["status"], "NEEDS_REVIEW")
            self.assertIn("多个文件", r["skip_reason"])

    def test_target_present_plus_old_review(self):
        self.dav.add_file(TARGET + "/ABC-125-LTX.mp4", 800 * MB)
        self.dav.add_file(TARGET + "/ABC-125.mp4", 500 * MB)
        rep = self.make().scan()
        self.assertEqual(rep.up_to_date, 1)
        self.assertEqual(rep.needs_review, 1)
        by = {r["orig_name"]: r for r in self.store.list_tasks()}
        self.assertEqual(by["ABC-125.mp4"]["status"], "NEEDS_REVIEW")

    def test_multipart_unparsed_junk_nondirectory(self):
        self.dav.add_file(TARGET + "/ABC-126-CD1.mp4", 500 * MB)
        self.dav.add_file(TARGET + "/random_video_name.mp4", 100 * MB)
        self.dav.add_file(TARGET + "/最新地址_直播.mp4", 1 * MB)
        self.dav.add_file(TARGET + "/readme.txt", 10)
        self.dav.add_file(TARGET + "/cover.jpg", 10)
        rep = self.make().scan()
        self.assertEqual(rep.video_files, 3)
        self.assertEqual(rep.non_video_files, 2)
        by = {r["orig_name"]: r for r in self.store.list_tasks()}
        self.assertNotIn("readme.txt", by)
        self.assertNotIn("cover.jpg", by)
        self.assertEqual(by["ABC-126-CD1.mp4"]["status"], "NEEDS_REVIEW")
        self.assertIn("多分段", by["ABC-126-CD1.mp4"]["skip_reason"])
        self.assertEqual(by["random_video_name.mp4"]["status"], "SKIP")
        self.assertIn("标识符", by["random_video_name.mp4"]["skip_reason"])
        self.assertEqual(by["最新地址_直播.mp4"]["status"], "SKIP")
        self.assertIn("广告", by["最新地址_直播.mp4"]["skip_reason"])

    def test_rescan_no_duplicates_and_recursive_control(self):
        self.dav.add_file(TARGET + "/sub/ABC-200.mp4", 500 * MB)
        self.dav.add_file(TARGET + "/ABC-201.mp4", 500 * MB)
        up = self.make()
        rep = up.scan()
        self.assertEqual(rep.video_files, 2)
        self.assertEqual(len(self.store.list_tasks()), 2)
        up.scan()
        self.assertEqual(len(self.store.list_tasks()), 2)

        up_flat = self.make(recursive=False)
        rep_flat = up_flat.scan()
        self.assertEqual(rep_flat.video_files, 1)

    def test_candidate_occupied_by_other_active_task(self):
        cand = TEMP + "/ABC-300-LTX.mp4"
        self.dav.add_file(TARGET + "/ABC-300.mp4", 500 * MB)
        self.dav.add_file(cand, 600 * MB)
        self.store.upsert_scan_task(
            {
                "media_key": "ABC-301", "target_root": TARGET,
                "orig_path": TARGET + "/ABC-301.mp4", "orig_parent": TARGET,
                "orig_name": "ABC-301.mp4", "orig_size": 1,
                "candidate_path": cand, "candidate_size": 600 * MB,
                "candidate_name": "ABC-300-LTX.mp4", "status": "READY",
            }
        )
        rep = self.make().scan()
        self.assertEqual(rep.needs_review, 1)
        row = [r for r in self.store.list_tasks() if r["media_key"] == "ABC-300"][0]
        self.assertEqual(row["status"], "NEEDS_REVIEW")
        self.assertIn("占用", row["skip_reason"])

    def test_dry_run_scan_has_no_side_effects(self):
        self.dav.add_file(TARGET + "/ABC-400.mp4", 500 * MB)
        self.dav.add_file(TEMP + "/ABC-400-LTX.mp4", 600 * MB)
        before = dict(self.dav.fs)
        up = self.make(dry_run=True)
        rep = up.scan()
        self.assertEqual(rep.ready, 1)
        self.assertEqual(self.dav.fs, before)
        self.assertEqual(self.dav.move_calls, [])

    def test_webdav_auth_failure_and_timeout_do_not_crash(self):
        self.dav.propfind_fail = lambda p: True
        rep = self.make().scan()
        self.assertEqual(rep.video_files, 0)
        self.assertEqual(self.store.list_tasks(), [])

        # partial timeout: only one subdir fails
        self.dav2 = MockDAV()
        self.dav2.add_dir(TARGET)
        self.dav2.add_dir(TARGET + "/sub")
        self.dav2.add_dir(TEMP)
        self.dav2.add_dir(BACKUP)
        self.dav2.add_file(TARGET + "/ABC-500.mp4", 500 * MB)
        self.dav2.add_file(TARGET + "/sub/ABC-501.mp4", 500 * MB)
        self.dav2.propfind_fail = lambda p: p.endswith("/sub")
        up = self.make(dav=self.dav2)
        rep2 = up.scan()
        self.assertEqual(rep2.video_files, 1)

    def test_avdb_submit_missing_candidate_once(self):
        self.dav.add_file(TARGET + "/ABC-600.mp4", 500 * MB)
        avdb = MockAVdb({"ABC-600": [{"tid": 88, "title": "ABC-600 LTX", "website": "ltx"}]})
        up = self.make(avdb=avdb, submit_candidates=True, dry_run=False)
        rep = up.scan()
        self.assertEqual(rep.pending, 1)
        self.assertEqual(rep.submitted_downloads, 1)
        self.assertEqual(avdb.submitted[0]["save_path"], TEMP)
        row = self.store.list_tasks()[0]
        self.assertEqual(row["submitted_tid"], 88)
        # second scan must not re-submit
        up.scan()
        self.assertEqual(len(avdb.submitted), 1)

    def test_auth_error_pauses_task(self):
        self.dav.add_file(TARGET + "/ABC-601.mp4", 500 * MB)
        self.dav.propfind_fail = lambda p: True
        rep = self.make().scan()
        self.assertGreaterEqual(rep.errors, 1)
        self.assertTrue(self.store.is_paused())


class ExecuteTests(CloudUpgraderCase):
    def _ready(self, **kw):
        old = TARGET + "/演员A/ABC-123.mp4"
        cand = TEMP + "/ABC-123-LTX.mp4"
        self.dav.add_file(old, 500 * MB)
        self.dav.add_file(cand, 600 * MB)
        up = self.make(**kw)
        up.scan()
        return up, old, cand

    def test_normal_replacement(self):
        up, old, cand = self._ready()
        new = TARGET + "/演员A/ABC-123-LTX.mp4"
        backup = BACKUP + "/演员A/ABC-123.mp4"
        summary = up.execute()
        self.assertEqual(summary["completed"], 1)
        self.assertNotIn(old, self.dav.fs)
        self.assertNotIn(cand, self.dav.fs)
        self.assertIn(new, self.dav.fs)
        self.assertIn(backup, self.dav.fs)
        self.assertEqual(self.dav.fs[new]["size"], 600 * MB)
        self.assertEqual(self.dav.fs[backup]["size"], 500 * MB)
        row = self.store.list_tasks()[0]
        self.assertEqual(row["status"], "COMPLETED")
        # original parent preserved, nothing flattened
        self.assertTrue(new.startswith(TARGET + "/演员A/"))

    def test_dry_run_execute_no_moves(self):
        up, old, cand = self._ready(dry_run=True)
        before = dict(self.dav.fs)
        summary = up.execute()
        self.assertEqual(summary["would_execute"], 1)
        self.assertEqual(summary["completed"], 0)
        self.assertEqual(self.dav.fs, before)
        self.assertEqual(self.dav.move_calls, [])
        row = self.store.list_tasks()[0]
        self.assertEqual(row["status"], "CONFIRMED")
        self.assertIn("演练模式", row["detail"])

    def test_dry_run_with_subtitle_has_plan_but_no_moves(self):
        base = TARGET + "/演员F/"
        self.dav.add_file(base + "SSNI-385-C.mp4", 500 * MB)
        self.dav.add_file(base + "SSNI-385-C.srt", 1000)
        self.dav.add_file(TEMP + "/SSNI-385-LTX-C.mp4", 600 * MB)
        up = self.make(dry_run=True)
        up.scan()
        before = dict(self.dav.fs)
        summary = up.execute()
        self.assertEqual(summary["would_execute"], 1)
        self.assertEqual(self.dav.fs, before)
        self.assertEqual(self.dav.move_calls, [])
        row = self.store.list_tasks()[0]
        self.assertIn("字幕：拟重命名 1 个", row["detail"])
        self.assertIn(base + "SSNI-385-C.srt", self.dav.fs)

    def test_manual_confirm_flow(self):
        up, old, cand = self._ready(require_manual_confirm=True)
        row = self.store.list_tasks()[0]
        self.assertEqual(row["status"], "READY")
        summary = up.execute()
        self.assertEqual(summary["executed"], 0)
        self.assertEqual(up.confirm_all_ready(), 1)
        self.assertEqual(self.store.get_task(row["id"])["status"], "CONFIRMED")
        summary2 = up.execute()
        self.assertEqual(summary2["completed"], 1)

    def test_move_failure_rolls_back(self):
        up, old, cand = self._ready()
        new = TARGET + "/演员A/ABC-123-LTX.mp4"

        def fail_new(src, dest):
            return dest == new

        self.dav.move_fail = fail_new
        summary = up.execute()
        self.assertEqual(summary["rolled_back"], 1)
        self.assertIn(old, self.dav.fs)
        self.assertIn(cand, self.dav.fs)
        self.assertNotIn(new, self.dav.fs)
        self.assertNotIn(BACKUP + "/演员A/ABC-123.mp4", self.dav.fs)
        self.assertEqual(self.store.list_tasks()[0]["status"], "ROLLED_BACK")

    def test_rollback_failure_marks_manual(self):
        up, old, cand = self._ready()
        new = TARGET + "/演员A/ABC-123-LTX.mp4"
        backup = BACKUP + "/演员A/ABC-123.mp4"
        self.dav.move_fail = lambda src, dest: dest == new or src == backup
        summary = up.execute()
        self.assertEqual(summary["failed"], 1)
        self.assertEqual(self.store.list_tasks()[0]["status"], "ROLLBACK_FAILED")
        self.assertIn(backup, self.dav.fs)

    def test_breaker_pauses_after_consecutive_failures(self):
        self.dav.add_file(TARGET + "/ABC-700.mp4", 500 * MB)
        self.dav.add_file(TEMP + "/ABC-700-LTX.mp4", 600 * MB)
        up = self.make(breaker_threshold=1)
        up.scan()
        self.dav.move_fail = lambda src, dest: True
        summary = up.execute()
        self.assertTrue(summary["breaker_tripped"])
        self.assertTrue(self.store.is_paused())
        # paused store blocks further execution
        summary2 = up.execute()
        self.assertTrue(summary2["paused"])

    def test_path_whitelist_rejects_tampered_row(self):
        up, old, cand = self._ready()
        row = self.store.list_tasks()[0]
        tampered = dict(row, orig_path="/other/user/file.mp4")
        with self.assertRaises(cu.CloudPathPolicyError):
            up.execute_task(tampered)

    def test_file_changed_before_execute(self):
        up, old, cand = self._ready()
        self.dav.fs[old]["size"] = 123
        summary = up.execute()
        self.assertEqual(summary["failed"], 1)
        self.assertEqual(self.store.list_tasks()[0]["status"], "NEEDS_REVIEW")

    def test_restore_backup_after_completion(self):
        up, old, cand = self._ready()
        new = TARGET + "/演员A/ABC-123-LTX.mp4"
        up.execute()
        row = self.store.list_tasks()[0]
        res = up.restore_backup(row["id"])
        self.assertTrue(res["ok"], res)
        self.assertIn(old, self.dav.fs)
        self.assertIn(cand, self.dav.fs)
        self.assertNotIn(new, self.dav.fs)
        self.assertEqual(self.store.get_task(row["id"])["status"], "RESTORED")

    def test_restore_backup_dry_run(self):
        up, old, cand = self._ready(dry_run=True)
        row = self.store.list_tasks()[0]
        res = up.restore_backup(row["id"])
        self.assertFalse(res["ok"])  # READY task can't restore


class RecoveryTests(CloudUpgraderCase):
    def _executing_row(self):
        self.dav.add_file(TARGET + "/演员A/ABC-123.mp4", 500 * MB)
        self.dav.add_file(TEMP + "/ABC-123-LTX.mp4", 600 * MB)
        up = self.make()
        up.scan()
        row = up.store.list_tasks()[0]
        return up, row

    def test_recover_after_old_moved_before_new(self):
        up, row = self._executing_row()
        old, backup, cand = row["orig_path"], row["backup_path"], row["candidate_path"]
        # Simulate crash right after step 1: old is in backup, candidate still in temp
        self.dav.fs[backup] = self.dav.fs.pop(old)
        self.store.update_task(row["id"], status="EXECUTING", step="move_old")
        out = up.recover_interrupted(force=True)
        self.assertEqual(out["recovered"], 1)
        done = self.store.get_task(row["id"])
        self.assertEqual(done["status"], "COMPLETED")
        self.assertIn(row["new_path"], self.dav.fs)
        self.assertNotIn(old, self.dav.fs)

    def test_recover_nothing_moved_resets_without_replay(self):
        up, row = self._executing_row()
        self.store.update_task(row["id"], status="EXECUTING", step="move_old")
        out = up.recover_interrupted(force=True)
        self.assertEqual(out["recovered"], 1)
        self.assertEqual(self.store.get_task(row["id"])["status"], "CONFIRMED")
        self.assertEqual(self.dav.move_calls, [])

    def test_recover_already_landed_marks_completed(self):
        up, row = self._executing_row()
        old, backup, cand, new = row["orig_path"], row["backup_path"], row["candidate_path"], row["new_path"]
        self.dav.fs[backup] = self.dav.fs.pop(old)
        self.dav.fs[new] = self.dav.fs.pop(cand)
        self.store.update_task(row["id"], status="EXECUTING", step="move_new")
        out = up.recover_interrupted(force=False)  # age < timeout -> skipped
        self.assertEqual(out["recovered"], 0)
        out2 = up.recover_interrupted(force=True)
        self.assertEqual(out2["recovered"], 1)
        self.assertEqual(self.store.get_task(row["id"])["status"], "COMPLETED")
        self.assertEqual(self.dav.move_calls, [])

    def test_recover_ambiguous_state_needs_review(self):
        up, row = self._executing_row()
        old, backup = row["orig_path"], row["backup_path"]
        # backup exists AND original still exists -> ambiguous
        self.dav.add_file(backup, 111)
        self.store.update_task(row["id"], status="EXECUTING", step="move_old")
        out = up.recover_interrupted(force=True)
        self.assertEqual(out["needs_review"], 1)
        self.assertEqual(self.store.get_task(row["id"])["status"], "NEEDS_REVIEW")

    def test_recover_old_file_intact_requeues_without_moves(self):
        up, row = self._executing_row()
        self.store.update_task(row["id"], status="EXECUTING", step="verify")
        out = up.recover_interrupted(force=True)
        self.assertEqual(out["recovered"], 1)
        self.assertEqual(self.store.get_task(row["id"])["status"], "CONFIRMED")
        self.assertIn(row["orig_path"], self.dav.fs)


class ConcurrencyTests(CloudUpgraderCase):
    def test_store_threaded_upsert_is_consistent(self):
        errors = []

        def worker(n):
            try:
                for i in range(10):
                    self.store.upsert_scan_task(
                        {
                            "media_key": f"ABC-{n}{i}", "target_root": TARGET,
                            "orig_path": f"{TARGET}/ABC-{n}{i}.mp4", "orig_parent": TARGET,
                            "orig_name": f"ABC-{n}{i}.mp4", "orig_size": 1, "status": "PENDING",
                        }
                    )
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(n,)) for n in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(self.store.list_tasks(limit=1000)), 50)

    def test_double_execute_same_task_not_replayed(self):
        self.dav.add_file(TARGET + "/ABC-900.mp4", 500 * MB)
        self.dav.add_file(TEMP + "/ABC-900-LTX.mp4", 600 * MB)
        up = self.make(max_per_run=1)
        up.scan()
        r1 = up.execute()
        r2 = up.execute()
        self.assertEqual(r1["completed"], 1)
        self.assertEqual(r2["executed"], 0)


class NewPathConversionTests(unittest.TestCase):
    def test_webdav_cd2_path_conversion_and_no_duplicates(self):
        self.assertEqual(
            cu.normalize_config_cloud_path("/115open/云下载/a b", "/115open"),
            "/云下载/a b",
        )
        self.assertEqual(
            cu.normalize_config_cloud_path("/云下载/a b", "/115open"),
            "/云下载/a b",
        )
        self.assertEqual(
            cu.normalize_config_cloud_path(
                "/dav/115open/%E4%BA%91%E4%B8%8B%E8%BD%BD/%E6%97%A5%E6%9C%AC-1080",
                "/115open",
            ),
            "/云下载/日本-1080",
        )
        self.assertEqual(
            cu.normalize_config_cloud_path(
                "http://192.168.2.6:19798/dav/115open/云下载/x", "/115open"
            ),
            "/云下载/x",
        )
        self.assertEqual(
            cu.to_cd2_path("/云下载/云端洗版临时目录", "/115open", "/115open"),
            "/115open/云下载/云端洗版临时目录",
        )
        # Already-native path must not get a second /115open
        self.assertEqual(
            cu.internal_to_cd2_path("/115open/云下载/x", "/115open"),
            "/115open/云下载/x",
        )
        self.assertEqual(
            cu.to_cd2_path("/115open/云下载/x", "", "/115open"),
            "/115open/云下载/x",
        )
        self.assertEqual(cu.to_cd2_path("/云下载/x", "", ""), "/云下载/x")
        # AVdb save_path must be relative to CD2 API token root_dir (avoids root/root duplication)
        self.assertEqual(
            cu.to_avdb_save_path(
                "/云下载/电视剧/洗板/云端洗版临时目录", "/115open", "/115open",
                "/115open/云下载/电视剧",
            ),
            "/洗板/云端洗版临时目录",
        )
        # No token root: preserve full CD2 native path (backwards compatible)
        self.assertEqual(
            cu.to_avdb_save_path("/云下载/云端洗版临时目录", "/115open", "/115open", ""),
            "/115open/云下载/云端洗版临时目录",
        )
        with self.assertRaises(cu.CloudPathPolicyError):
            cu.to_avdb_save_path("/其他目录/x", "", "/115open", "/115open/云下载/电视剧")

    def test_webdav_build_url_avoids_double_dav_or_root(self):
        dav = WebDAVClient("http://127.0.0.1:19798/dav")
        url = dav.build_url("/dav/115open/云下载/a.mp4")
        self.assertEqual(
            url, "http://127.0.0.1:19798/dav/115open/%E4%BA%91%E4%B8%8B%E8%BD%BD/a.mp4"
        )
        self.assertNotIn("/dav/dav", url)
        dav2 = WebDAVClient("http://host:19798/dav/115open")
        url2 = dav2.build_url("/115open/云下载/a.mp4")
        self.assertEqual(
            url2, "http://host:19798/dav/115open/%E4%BA%91%E4%B8%8B%E8%BD%BD/a.mp4"
        )
        self.assertNotIn("/115open/115open", url2)

    def test_resolve_exclude_dirs_forms_and_boundaries(self):
        target = "/云下载/电视剧/日本-1080"
        got = cu.resolve_exclude_dirs(
            target,
            ["日本-1080/日本-LTX\n日本-LTX-2,%E6%97%A5%E6%9C%AC-1080/%E8%8A%B1%E7%B5%AE"],
            "",
        )
        self.assertEqual(
            got,
            [
                target + "/日本-LTX",
                target + "/日本-LTX-2",
                target + "/花絮",
            ],
        )
        rooted = cu.resolve_exclude_dirs(target, ["/云下载/电视剧/日本-1080/a b/子目录"], "")
        self.assertEqual(rooted, [target + "/a b/子目录"])
        with self.assertRaises(cu.CloudPathPolicyError):
            cu.resolve_exclude_dirs(target, [target], "")
        with self.assertRaises(cu.CloudPathPolicyError):
            cu.resolve_exclude_dirs(target, ["/云下载/其他目录"], "")


class FilterAndRecognitionTests(CloudUpgraderCase):
    def test_exclude_subtrees_defaults_and_report_counts(self):
        self.dav.add_file(TARGET + "/日本-LTX/ABC-100.mp4", 500 * MB)
        self.dav.add_file(TARGET + "/日本-LTX/深层/ABC-101.mp4", 500 * MB)
        self.dav.add_file(TARGET + "/日本-LTX-2/ABC-102.mp4", 500 * MB)
        self.dav.add_file(TARGET + "/trailers/ABC-103.mp4", 500 * MB)
        self.dav.add_file(TARGET + "/演员A/backdrops/ABC-104.mp4", 500 * MB)
        self.dav.add_file(TARGET + "/演员A/extrafanart/1.mp4", 500 * MB)
        self.dav.add_file(TARGET + "/演员A/ABC-200.mp4", 500 * MB)
        self.dav.add_file(TEMP + "/ABC-200-LTX.mp4", 600 * MB)
        up = self.make(exclude_dirs=["日本-1080/日本-LTX\n日本-LTX-2"])
        rep = up.scan()
        self.assertEqual(rep.video_files, 1)
        self.assertEqual(rep.ready, 1)
        self.assertGreaterEqual(rep.excluded_dirs, 5)
        rows = self.store.list_tasks()
        self.assertEqual([r["orig_name"] for r in rows], ["ABC-200.mp4"])
        self.assertEqual(rows[0]["media_key"], "ABC-200")

    def test_deep_recursive_parent_fallback_conflict_and_metadata_untouched(self):
        deep = TARGET + "/JAV_output/演员分类/SSNI-378-C 演员名称"
        self.dav.add_file(deep + "/SSNI-378-C.mp4", 500 * MB)
        self.dav.add_file(deep + "/SSNI-378-C.nfo", 100)
        self.dav.add_file(deep + "/SSNI-378-C-poster.jpg", 120)
        self.dav.add_file(deep + "/fanart.jpg", 130)
        self.dav.add_file(deep + "/extrafanart/1.jpg", 140)
        fallback = TARGET + "/SSNI-380-C 演员/random title.mp4"
        self.dav.add_file(fallback, 500 * MB)
        conflict = TARGET + "/SSNI-379-C 演员/ABC-123.mp4"
        self.dav.add_file(conflict, 500 * MB)
        meta_before = {
            deep + "/SSNI-378-C.nfo": dict(self.dav.fs[deep + "/SSNI-378-C.nfo"]),
            deep + "/fanart.jpg": dict(self.dav.fs[deep + "/fanart.jpg"]),
        }
        rep = self.make().scan()
        self.assertEqual(rep.video_files, 3)
        rows = {r["orig_path"]: r for r in self.store.list_tasks()}
        self.assertEqual(rows[deep + "/SSNI-378-C.mp4"]["media_key"], "SSNI-378")
        self.assertEqual(rows[fallback]["media_key"], "SSNI-380")
        self.assertEqual(rows[conflict]["status"], "SKIP")
        self.assertIn("冲突", rows[conflict]["skip_reason"])
        for meta in (deep + "/SSNI-378-C.nfo", deep + "/fanart.jpg"):
            self.assertNotIn(meta, rows)
            self.assertEqual(self.dav.fs[meta], meta_before[meta])


class NamingSubtitleAndCandidateTests(CloudUpgraderCase):
    def test_new_name_rules_and_c_confirmed_only_from_candidate(self):
        self.dav.add_file(TARGET + "/演员A/ABC-123.mp4", 500 * MB)
        self.dav.add_file(TEMP + "/[site] ABC-123 LTX 1080p.mkv", 600 * MB)
        self.dav.add_file(TARGET + "/演员A/ABC-124-C.mp4", 500 * MB)
        self.dav.add_file(TEMP + "/演员A/ABC-124-LTX.mp4", 600 * MB)
        self.dav.add_file(TARGET + "/演员A/ABC-125.mp4", 500 * MB)
        self.dav.add_file(TEMP + "/ABC-125-LTX-C.mp4", 600 * MB)
        self.dav.add_file(TARGET + "/演员A/ABC-126.mp4", 500 * MB)
        self.dav.add_file(TEMP + "/ABC-126-LTX.mp4", 600 * MB)
        self.dav.add_file(TEMP + "/ABC-126-LTX.chs.srt", 1000)
        rep = self.make().scan()
        self.assertEqual(rep.ready, 4)
        rows = {r["orig_name"]: r for r in self.store.list_tasks()}
        self.assertEqual(rows["ABC-123.mp4"]["new_path"], TARGET + "/演员A/ABC-123-LTX.mkv")
        self.assertEqual(rows["ABC-124-C.mp4"]["new_path"], TARGET + "/演员A/ABC-124-LTX.mp4")
        self.assertEqual(rows["ABC-125.mp4"]["new_path"], TARGET + "/演员A/ABC-125-LTX-C.mp4")
        self.assertEqual(rows["ABC-126.mp4"]["new_path"], TARGET + "/演员A/ABC-126-LTX-C.mp4")

    def test_name_conflict_requires_review_and_never_overwrites(self):
        self.dav.add_file(TARGET + "/演员A/ABC-127.mp4", 500 * MB)
        existing = TARGET + "/演员A/ABC-127-LTX.mp4"
        self.dav.add_file(existing, 500 * MB)
        self.dav.add_file(TEMP + "/ABC-127-LTX.mp4", 600 * MB)
        up = self.make()
        up.scan()
        rows = {r["orig_name"]: r for r in self.store.list_tasks()}
        self.assertEqual(rows["ABC-127.mp4"]["status"], "NEEDS_REVIEW")
        self.assertEqual(rows["ABC-127-LTX.mp4"]["status"], "UP_TO_DATE")
        up.execute()
        self.assertEqual(self.dav.fs[existing]["size"], 500 * MB)
        self.assertEqual(self.dav.move_calls, [])

    def test_subtitle_rename_execute_restore_and_metadata_preserved(self):
        base = TARGET + "/演员A/"
        old = base + "SSNI-378-C.mp4"
        self.dav.add_file(old, 500 * MB)
        subs = ["SSNI-378-C.srt", "SSNI-378-C.chs.ass", "SSNI-378-C.idx", "SSNI-378-C.sub"]
        for name in subs:
            self.dav.add_file(base + name, 1000)
        unrelated = base + "SSNI-378-其他.srt"
        nfo = base + "SSNI-378-C.nfo"
        poster = base + "SSNI-378-C-poster.jpg"
        self.dav.add_file(unrelated, 1000)
        self.dav.add_file(nfo, 100)
        self.dav.add_file(poster, 100)
        self.dav.add_file(TEMP + "/SSNI-378-LTX-C.mp4", 600 * MB)
        nfo_before = dict(self.dav.fs[nfo])
        poster_before = dict(self.dav.fs[poster])
        up = self.make()
        rep = up.scan()
        self.assertEqual(rep.ready, 1)
        self.assertEqual(rep.subtitles_planned, 4)
        row = self.store.list_tasks()[0]
        plans = json.loads(row["subtitle_plan"])
        self.assertEqual(sum(1 for p in plans if p["action"] == "rename"), 4)
        summary = up.execute()
        self.assertEqual(summary["completed"], 1)
        new_video = base + "SSNI-378-LTX-C.mp4"
        self.assertIn(new_video, self.dav.fs)
        self.assertIn(BACKUP + "/演员A/SSNI-378-C.mp4", self.dav.fs)
        expected_new_subs = [
            "SSNI-378-LTX-C.srt",
            "SSNI-378-LTX-C.chs.ass",
            "SSNI-378-LTX-C.idx",
            "SSNI-378-LTX-C.sub",
        ]
        for old_sub, new_sub in zip(subs, expected_new_subs):
            self.assertIn(base + new_sub, self.dav.fs)
            self.assertNotIn(base + old_sub, self.dav.fs)
        self.assertIn(unrelated, self.dav.fs)
        self.assertEqual(self.dav.fs[nfo], nfo_before)
        self.assertEqual(self.dav.fs[poster], poster_before)
        row = self.store.list_tasks()[0]
        self.assertEqual(row["subtitle_status"], "renamed")
        self.assertIn("已重命名", row["subtitle_detail"])
        # Restore old video also restores subtitle names
        res = up.restore_backup(row["id"])
        self.assertTrue(res["ok"], res)
        self.assertIn(old, self.dav.fs)
        self.assertNotIn(new_video, self.dav.fs)
        self.assertIn(base + "SSNI-378-C.srt", self.dav.fs)
        self.assertNotIn(base + "SSNI-378-LTX-C.srt", self.dav.fs)
        self.assertEqual(self.dav.fs[nfo], nfo_before)

    def test_subtitle_conflict_keeps_old_and_no_overwrite(self):
        base = TARGET + "/演员B/"
        self.dav.add_file(base + "SSNI-381-C.mp4", 500 * MB)
        old_sub = base + "SSNI-381-C.srt"
        existing_new_sub = base + "SSNI-381-LTX-C.srt"
        self.dav.add_file(old_sub, 1000)
        self.dav.add_file(existing_new_sub, 9999)
        self.dav.add_file(TEMP + "/SSNI-381-LTX-C.mp4", 600 * MB)
        up = self.make()
        up.scan()
        row = self.store.list_tasks()[0]
        plans = json.loads(row["subtitle_plan"])
        self.assertEqual(plans[0]["action"], "keep")
        self.assertIn("禁止覆盖", plans[0]["reason"])
        up.execute()
        self.assertIn(base + "SSNI-381-LTX-C.mp4", self.dav.fs)
        self.assertIn(old_sub, self.dav.fs)
        self.assertIn(existing_new_sub, self.dav.fs)
        self.assertEqual(self.dav.fs[existing_new_sub]["size"], 9999)
        row = self.store.list_tasks()[0]
        self.assertEqual(row["subtitle_status"], "kept")

    def test_subtitle_failure_reverts_already_moved(self):
        base = TARGET + "/演员C/"
        self.dav.add_file(base + "SSNI-382-C.mp4", 500 * MB)
        old_ass = base + "SSNI-382-C.ass"
        old_srt = base + "SSNI-382-C.srt"
        self.dav.add_file(old_ass, 1000)
        self.dav.add_file(old_srt, 1000)
        self.dav.add_file(TEMP + "/SSNI-382-LTX-C.mp4", 600 * MB)
        up = self.make()
        up.scan()
        self.dav.move_fail = lambda src, dst: dst.endswith("SSNI-382-LTX-C.srt")
        summary = up.execute()
        self.assertEqual(summary["completed"], 1)
        self.assertIn(old_ass, self.dav.fs)
        self.assertIn(old_srt, self.dav.fs)
        self.assertNotIn(base + "SSNI-382-LTX-C.ass", self.dav.fs)
        row = self.store.list_tasks()[0]
        self.assertEqual(row["subtitle_status"], "failed")
        self.assertIn("保留原字幕", row["subtitle_detail"])

    def test_subtitle_ambiguous_association_kept(self):
        video = {"path": TARGET + "/x/ABC-132.mp4", "name": "ABC-132.mp4", "orig_parent": TARGET + "/x"}
        other = {"path": TARGET + "/x/ABC-132-C.mp4", "name": "ABC-132-C.mp4"}
        subs = [{"path": TARGET + "/x/ABC-132-C.srt", "name": "ABC-132-C.srt"}]
        plans = cu.build_subtitle_plan(video, "ABC-132-LTX.mp4", subs, [other], True, set())
        self.assertEqual(plans[0]["action"], "keep")
        self.assertIn("多个视频", plans[0]["reason"])

    def test_subtitle_rename_disabled_keeps_original(self):
        base = TARGET + "/演员E/"
        self.dav.add_file(base + "SSNI-384.mp4", 500 * MB)
        self.dav.add_file(base + "SSNI-384.srt", 1000)
        self.dav.add_file(TEMP + "/SSNI-384-LTX.mp4", 600 * MB)
        up = self.make(rename_subtitles=False)
        up.scan()
        up.execute()
        self.assertIn(base + "SSNI-384.srt", self.dav.fs)
        self.assertNotIn(base + "SSNI-384-LTX.srt", self.dav.fs)
        row = self.store.list_tasks()[0]
        self.assertEqual(row["subtitle_status"], "kept")

    def test_expected_candidate_size_blocks_incomplete_download(self):
        self.dav.add_file(TARGET + "/ABC-700.mp4", 500 * MB)
        cand = TEMP + "/ABC-700-LTX.mp4"
        self.dav.add_file(cand, 0)
        rep0 = self.make().scan()
        self.assertEqual(rep0.candidates_found, 0)
        self.assertEqual(rep0.pending, 1)
        avdb = MockAVdb({"ABC-700": [{"tid": 9, "size_bytes": 555}]})
        up = self.make(avdb=avdb, submit_candidates=True, require_manual_confirm=True)
        rep1 = up.scan()
        self.assertEqual(rep1.submitted_downloads, 1)
        row = [r for r in self.store.list_tasks() if r["media_key"] == "ABC-700"][0]
        self.assertEqual(row["submitted_tid"], 9)
        self.assertEqual(row["expected_size"], 555)
        self.dav.fs[cand]["size"] = 100
        up.scan()
        row = [r for r in self.store.list_tasks() if r["media_key"] == "ABC-700"][0]
        self.assertEqual(row["status"], "PENDING")
        self.assertIn("尚未下载完整", row["skip_reason"])
        self.assertEqual(self.dav.move_calls, [])
        self.dav.fs[cand]["size"] = 555
        up.scan()
        row = [r for r in self.store.list_tasks() if r["media_key"] == "ABC-700"][0]
        self.assertEqual(row["status"], "READY")
        self.assertEqual(row["new_path"], TARGET + "/ABC-700-LTX.mp4")

    def test_avdb_save_path_converted_to_cd2_native(self):
        dav = MockDAV()
        target = "/云下载/电视剧/日本-1080"
        temp = "/云下载/临时"
        backup = "/云下载/备份"
        dav.add_file(target + "/ABC-710.mp4", 500 * MB)
        dav.add_dir(temp)
        dav.add_dir(backup)
        avdb = MockAVdb({"ABC-710": [{"tid": 77}]})
        up = cu.CloudUpgrader(
            dav=dav, store=self.store, target_root=target, temp_root=temp,
            backup_root=backup, region="JP", dry_run=False, require_manual_confirm=False,
            request_interval=0.0, avdb=avdb, submit_candidates=True,
            dav_root_prefix="/115open", cd2_root_prefix="/115open",
            logger_fn=self.logs.append,
        )
        rep = up.scan()
        self.assertEqual(rep.submitted_downloads, 1)
        self.assertEqual(avdb.submitted[0]["save_path"], "/115open/云下载/临时")
        self.assertNotIn("/115open/115open", avdb.submitted[0]["save_path"])

    def test_recover_step_subtitles_applies_pending_rename(self):
        base = TARGET + "/演员D/"
        old = base + "SSNI-383-C.mp4"
        old_sub = base + "SSNI-383-C.srt"
        self.dav.add_file(old, 500 * MB)
        self.dav.add_file(old_sub, 1000)
        self.dav.add_file(TEMP + "/SSNI-383-LTX-C.mp4", 600 * MB)
        up = self.make()
        up.scan()
        row = self.store.list_tasks()[0]
        self.dav.fs[row["backup_path"]] = self.dav.fs.pop(old)
        self.dav.fs[row["new_path"]] = self.dav.fs.pop(row["candidate_path"])
        self.store.update_task(row["id"], status="EXECUTING", step="subtitles")
        out = up.recover_interrupted(force=True)
        self.assertEqual(out["completed"], 1)
        self.assertIn(base + "SSNI-383-LTX-C.mp4", self.dav.fs)
        self.assertIn(base + "SSNI-383-LTX-C.srt", self.dav.fs)
        self.assertNotIn(old_sub, self.dav.fs)
        self.assertEqual(self.store.get_task(row["id"])["status"], "COMPLETED")


if __name__ == "__main__":
    unittest.main()
