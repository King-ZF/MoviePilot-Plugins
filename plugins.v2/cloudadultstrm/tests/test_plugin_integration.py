"""Plugin lifecycle / UI / pure-cloud acceptance tests with MoviePilot stubs."""
from __future__ import annotations

import shutil
import tempfile
import threading
import time
import unittest
from pathlib import Path

from support import MockAVdb, MockDAV, load_plugin_class

CloudAdultStrm = load_plugin_class()

TARGET = "/云下载/电视剧/日本-1080"
TEMP = "/云下载/云端洗版临时目录"
BACKUP = "/云下载/云端洗版备份"
MB = 1024 * 1024


def _walk_components(nodes):
    for n in nodes or []:
        if isinstance(n, dict):
            yield n
            yield from _walk_components(n.get("content"))


class PluginIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="cu-plugin-")
        self.dav = MockDAV()
        self.dav.add_dir(TARGET)
        self.dav.add_dir(TEMP)
        self.dav.add_dir(BACKUP)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def build_plugin(self, config: dict):
        p = CloudAdultStrm()
        p.get_data_path = lambda: self.tmp  # type: ignore[method-assign]
        if config.get("enabled"):
            p._build_dav = lambda retries=4: self.dav  # type: ignore[method-assign]
        p.init_plugin(config)
        return p

    def cloud_config(self, **over):
        cfg = {
            "enabled": True,
            "notify": True,
            "webdav_url": "http://mock.local/dav",
            "webdav_user": "u",
            "webdav_pass": "super-secret-password",
            "cu_enabled": True,
            "cu_dry_run": False,
            "cu_target_root": TARGET,
            "cu_temp_root": TEMP,
            "cu_backup_root": BACKUP,
            "cu_require_manual_confirm": False,
            "cu_request_interval": 0,
            "cu_region": "JP",
        }
        cfg.update(over)
        return cfg

    # -- default-off & lossless config ----------------------------------
    def test_default_off_keeps_old_behaviour(self):
        p = self.build_plugin({"enabled": True, "webdav_url": "http://mock.local/dav"})
        self.assertFalse(p._cu_enabled)
        self.assertTrue(p._cu_dry_run)
        services = p.get_service()
        self.assertNotIn("CloudAdultStrm_cloud_upgrade", [s["id"] for s in services])
        self.assertIsNone(p.run_cloud_upgrade_task())
        self.assertEqual(self.dav.move_calls, [])
        # old config parsing untouched
        self.assertTrue(p._organize_dry_run)
        self.assertTrue(p._ltx_dry_run)
        self.assertFalse(p._ltx_enabled)

    def test_old_config_parses_identically(self):
        cfg = {
            "enabled": True,
            "webdav_url": "http://x/dav",
            "zones": ["JP", "EN"],
            "cloud_staging_root": "/115open/云下载/adult",
            "cloud_inbox_root": "/115open/media/adult/inbox",
            "local_inbox_root": "/strm/inbox",
            "local_library_root": "/media/adult",
            "organize_cron": "5 * * * *",
            "ltx_batch_limit": 7,
        }
        p = self.build_plugin(cfg)
        self.assertEqual(len(p._rules), 2)
        self.assertEqual(p._organize_cron, "5 * * * *")
        self.assertEqual(p._ltx_batch_limit, 7)
        self.assertFalse(p._cu_enabled)

    def test_init_plugin_is_repeatable_and_idempotent(self):
        p = self.build_plugin(self.cloud_config())
        p._cu_store.upsert_scan_task({
            "media_key": "KEEP-1", "target_root": TARGET,
            "orig_path": TARGET + "/KEEP-1.mp4", "orig_parent": TARGET,
            "orig_name": "KEEP-1.mp4", "orig_size": 1, "status": "PENDING",
        })
        p.init_plugin(self.cloud_config())
        # re-init keeps history and never registers duplicate services
        self.assertIsNotNone(p._cu_store.list_tasks())
        self.assertEqual(p._cu_store.list_tasks()[0]["media_key"], "KEEP-1")
        ids = [s["id"] for s in p.get_service()]
        self.assertEqual(ids.count("CloudAdultStrm_cloud_upgrade"), 1)
        # no cloud service when disabled
        p2 = self.build_plugin(self.cloud_config(cu_enabled=False))
        self.assertNotIn("CloudAdultStrm_cloud_upgrade", [s["id"] for s in p2.get_service()])

    def test_one_shot_flags_reset_after_save(self):
        cfg = self.cloud_config(run_cu_scan_now=True, run_cu_execute_now=True)
        p = self.build_plugin(cfg)
        saved = p._saved_config
        self.assertFalse(saved.get("run_cu_scan_now"))
        self.assertFalse(saved.get("run_cu_execute_now"))
        # Background one-shot threads finish; lock is released for subsequent tests
        p.stop_service()
        deadline = time.time() + 3
        while p._cu_lock.locked() and time.time() < deadline:
            time.sleep(0.02)
        self.assertFalse(p._cu_lock.locked())
        # Calling save again with same stale config would not re-trigger because stored flags are false
        time.sleep(0.05)

    def test_one_shot_scan_actually_runs_and_records_result(self):
        self.dav.add_file(TARGET + "/ABC-820.mp4", 500 * MB)
        p = self.build_plugin(self.cloud_config(run_cu_scan_now=True))
        deadline = time.time() + 3
        while time.time() < deadline and p.get_data("last_cu_scan_summary") is None:
            time.sleep(0.02)
        summary = p.get_data("last_cu_scan_summary")
        self.assertIsNotNone(summary)
        self.assertEqual(summary["video_files"], 1)
        self.assertFalse(p._saved_config.get("run_cu_scan_now"))
        self.assertEqual(len(p._cu_store.list_tasks()), 1)

    def test_form_has_new_tab_and_preserves_old_tabs(self):
        p = self.build_plugin({})
        form, defaults = p.get_form()
        tabs = [n.get("text") for n in _walk_components(form) if n.get("component") == "VTab"]
        for name in ("连接与目录", "云端清洗转移", "Emby 删片清 115", "媒体库健康巡检", "LTX 破解洗版", "115 网盘直接洗版"):
            self.assertIn(name, tabs)
        models = {n.get("props", {}).get("model") for n in _walk_components(form) if n.get("props", {}).get("model")}
        for key in (
            "cu_enabled", "cu_dry_run", "cu_target_root", "cu_temp_root", "cu_backup_root",
            "cu_recursive", "cu_target_keywords", "cu_cron", "cu_max_per_run", "cu_max_concurrency",
            "cu_request_interval", "cu_max_retries", "cu_task_timeout", "cu_breaker_threshold",
            "cu_require_manual_confirm", "run_cu_test_now", "run_cu_scan_now", "run_cu_dry_report_now",
            "run_cu_confirm_all_now", "run_cu_execute_now", "run_cu_pause_now", "run_cu_resume_now",
            "run_cu_recover_now", "run_cu_restore_now", "cu_restore_task_id",
            "cu_exclude_dirs", "cu_dav_root_prefix", "cu_cd2_root_prefix", "cu_cd2_token_root",
            "cu_rename_subtitles",
        ):
            self.assertIn(key, models)
        self.assertFalse(defaults["cu_enabled"])
        self.assertTrue(defaults["cu_dry_run"])
        self.assertEqual(defaults["cu_dav_root_prefix"], "/115open")
        self.assertEqual(defaults["cu_cd2_root_prefix"], "/115open")
        self.assertEqual(defaults["cu_cd2_token_root"], "")
        self.assertTrue(defaults["cu_rename_subtitles"])
        # original defaults preserved
        self.assertTrue(defaults["organize_dry_run"])
        self.assertFalse(defaults["ltx_enabled"])
        self.assertEqual(defaults["webdav_url"], "http://127.0.0.1:19798/dav")

    # -- pure cloud acceptance ------------------------------------------
    def test_pure_cloud_scan_execute_without_strm_nfo_emby(self):
        old = TARGET + "/演员A/ABC-123.mp4"
        cand = TEMP + "/ABC-123-LTX.mp4"
        self.dav.add_file(old, 500 * MB)
        self.dav.add_file(cand, 600 * MB)
        p = self.build_plugin(self.cloud_config())
        # Ensure the old modules are never invoked by the cloud pipeline
        for name in ("run_organize_task", "run_inspect_task", "run_ltx_upgrade_task", "rebuild_inode_index"):
            setattr(p, name, lambda *a, **k: (_ for _ in ()).throw(AssertionError(f"{name} must not run")))

        res = p.run_cloud_upgrade_task()
        self.assertIsNotNone(res)
        self.assertEqual(res["execute"]["completed"], 1)
        new = TARGET + "/演员A/ABC-123-LTX.mp4"
        backup = BACKUP + "/演员A/ABC-123.mp4"
        self.assertIn(new, self.dav.fs)
        self.assertIn(backup, self.dav.fs)
        self.assertNotIn(old, self.dav.fs)
        # isolated from legacy audits
        self.assertIsNone(p.get_data("delete_audit"))
        self.assertIsNone(p.get_data("organize_audit"))
        self.assertIsNone(p.get_data("last_ltx_summary"))
        # no password leaked into notifications
        for msg in p._messages:
            self.assertNotIn("super-secret-password", str(msg))
        # dashboard section renders and is isolated
        page = p.get_page()
        text_dump = str(page)
        self.assertIn("115 网盘直接洗版", text_dump)
        self.assertIn("COMPLETED", str(p._cu_store.list_tasks()[0]["status"]))

    def test_dashboard_works_without_legacy_config_and_shows_required_metrics(self):
        self.dav.add_file(TARGET + "/演员A/ABC-800.mp4", 500 * MB)
        self.dav.add_file(TARGET + "/演员A/ABC-800-C.srt", 100)
        self.dav.add_file(TARGET + "/日本-LTX/ABC-801.mp4", 500 * MB)
        self.dav.add_file(TEMP + "/ABC-800-LTX-C.mp4", 600 * MB)
        p = self.build_plugin(
            self.cloud_config(cu_require_manual_confirm=True, cu_exclude_dirs="日本-LTX")
        )
        # No legacy zones / health / LTX / STRM data exist at all
        self.assertIsNone(p.get_data("last_health_report"))
        self.assertIsNone(p.get_data("last_ltx_summary"))
        res = p.run_cloud_upgrade_task()
        self.assertIsNotNone(res)
        page = str(p.get_page())
        self.assertNotIn("请先配置分区规则", page)
        for text in (
            "115 网盘直接洗版",
            "扫描视频 1",
            "排除目录 1",
            "重复标识",
            "候选文件 1",
            "候选下载状态",
            "字幕保留/重命名结果",
            "回滚/恢复状态",
            "最终文件（新路径）",
            "备份路径",
        ):
            self.assertIn(text, page)
        row = p._cu_store.list_tasks()[0]
        self.assertIn(row["new_path"], page)
        self.assertIn(row["backup_path"], page)
        self.assertEqual(row["media_key"], "ABC-800")

    def test_plugin_avdb_submit_uses_cd2_native_save_path(self):
        self.dav.add_file(TARGET + "/ABC-810.mp4", 500 * MB)
        avdb = MockAVdb({"ABC-810": [{"tid": 123, "size_bytes": 777}]})
        cfg = self.cloud_config(
            avdb_url="http://avdb.local", cu_submit_candidates=True, cu_require_manual_confirm=True
        )
        p = self.build_plugin(cfg)
        p._build_avdb = lambda: avdb  # type: ignore[method-assign]
        res = p.run_cloud_upgrade_scan_task()
        self.assertIsNotNone(res)
        self.assertEqual(res["submitted_downloads"], 1)
        self.assertEqual(avdb.submitted[0]["save_path"], "/115open" + TEMP)
        self.assertNotIn("/115open/115open", avdb.submitted[0]["save_path"])
        row = p._cu_store.list_tasks()[0]
        self.assertEqual(row["submitted_tid"], 123)
        self.assertEqual(row["expected_size"], 777)

    def test_plugin_avdb_submit_relative_to_cd2_token_root(self):
        self.dav.add_file(TARGET + "/ABC-811.mp4", 500 * MB)
        avdb = MockAVdb({"ABC-811": [{"tid": 456, "size_bytes": 888}]})
        cfg = self.cloud_config(
            avdb_url="http://avdb.local", cu_submit_candidates=True,
            cu_require_manual_confirm=True, cu_cd2_token_root="/115open/云下载",
        )
        p = self.build_plugin(cfg)
        p._build_avdb = lambda: avdb  # type: ignore[method-assign]
        res = p.run_cloud_upgrade_scan_task()
        self.assertIsNotNone(res)
        self.assertEqual(res["submitted_downloads"], 1)
        self.assertEqual(avdb.submitted[0]["save_path"], "/云端洗版临时目录")
        self.assertNotIn("/115open/115open", avdb.submitted[0]["save_path"])

    def test_dashboard_status_filter(self):
        self.dav.add_file(TARGET + "/ABC-123.mp4", 500 * MB)
        p = self.build_plugin(self.cloud_config(cu_dry_run=True, cu_dashboard_status="PENDING"))
        p.run_cloud_upgrade_scan_task()
        page = str(p.get_page())
        self.assertIn("当前筛选：PENDING", page)
        self.assertIn("ABC-123", page)
        p2 = self.build_plugin(self.cloud_config(cu_dry_run=True, cu_dashboard_status="COMPLETED"))
        page2 = str(p2.get_page())
        self.assertIn("当前筛选：COMPLETED", page2)
        self.assertIn("当前筛选条件下暂无任务记录", page2)

    def test_concurrent_manual_and_cron_are_serialized(self):
        p = self.build_plugin(self.cloud_config())
        p._cu_lock.acquire()
        try:
            self.assertIsNone(p.run_cloud_upgrade_task())
            self.assertIsNone(p.run_cloud_upgrade_execute_task())
            self.assertIsNone(p.run_cloud_upgrade_scan_task())
        finally:
            p._cu_lock.release()
        self.assertEqual(self.dav.move_calls, [])

    def test_pause_resume_and_breaker(self):
        self.dav.add_file(TARGET + "/ABC-123.mp4", 500 * MB)
        self.dav.add_file(TEMP + "/ABC-123-LTX.mp4", 600 * MB)
        p = self.build_plugin(self.cloud_config())
        p.run_cloud_upgrade_scan_task()
        p.run_cloud_upgrade_pause(True)
        self.assertTrue(p._cu_store.is_paused())
        res = p.run_cloud_upgrade_execute_task()
        self.assertTrue(res["paused"])
        self.assertEqual(self.dav.move_calls, [])
        p.run_cloud_upgrade_pause(False)
        self.assertFalse(p._cu_store.is_paused())
        p.run_cloud_upgrade_execute_task()
        self.assertEqual(len(self.dav.move_calls), 2)

    def test_confirm_all_and_restore_via_plugin_methods(self):
        self.dav.add_file(TARGET + "/ABC-123.mp4", 500 * MB)
        self.dav.add_file(TEMP + "/ABC-123-LTX.mp4", 600 * MB)
        p = self.build_plugin(self.cloud_config(cu_require_manual_confirm=True))
        p.run_cloud_upgrade_scan_task()
        self.assertEqual(p._cu_store.list_tasks()[0]["status"], "READY")
        self.assertEqual(p.run_cloud_upgrade_confirm_all()["confirmed"], 1)
        p.run_cloud_upgrade_execute_task()
        task = p._cu_store.list_tasks()[0]
        self.assertEqual(task["status"], "COMPLETED")
        rr = p.run_cloud_upgrade_restore_task(str(task["id"]))
        self.assertTrue(rr["ok"])
        self.assertIn(TARGET + "/ABC-123.mp4", self.dav.fs)
        # invalid id is rejected gracefully
        bad = p.run_cloud_upgrade_restore_task("not-a-number")
        self.assertFalse(bad["ok"])

    def test_recover_via_plugin(self):
        old = TARGET + "/演员A/ABC-123.mp4"
        self.dav.add_file(old, 500 * MB)
        self.dav.add_file(TEMP + "/ABC-123-LTX.mp4", 600 * MB)
        p = self.build_plugin(self.cloud_config())
        p.run_cloud_upgrade_scan_task()
        task = p._cu_store.list_tasks()[0]
        # simulate crash after old moved to backup
        self.dav.fs[task["backup_path"]] = self.dav.fs.pop(old)
        p._cu_store.update_task(task["id"], status="EXECUTING", step="move_old")
        out = p.run_cloud_upgrade_recover_task()
        self.assertEqual(out["recovered"], 1)
        self.assertEqual(p._cu_store.get_task(task["id"])["status"], "COMPLETED")

    def test_test_connection_and_stop_service(self):
        p = self.build_plugin(self.cloud_config())
        res = p.run_cloud_upgrade_test_task()
        self.assertTrue(res["ok"], res)
        p.stop_service()
        self.assertTrue(p._cu_stop_event.is_set())

    def test_invalid_roots_rejected_via_plugin(self):
        p = self.build_plugin(self.cloud_config(cu_backup_root=TARGET + "/backup"))
        res = p.run_cloud_upgrade_scan_task()
        self.assertIsNone(res)
        self.assertEqual(self.dav.move_calls, [])
        self.assertTrue(any("目录边界校验失败" in str(m) for m in p._messages))

    def test_disabled_plugin_guards(self):
        p = self.build_plugin(self.cloud_config(enabled=False))
        self.assertFalse(p.get_state())
        self.assertIsNone(p.run_cloud_upgrade_scan_task())
        self.assertEqual(self.dav.move_calls, [])


if __name__ == "__main__":
    unittest.main()
