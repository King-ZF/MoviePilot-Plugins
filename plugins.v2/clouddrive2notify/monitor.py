"""Edge-triggered proactive health monitor for CloudDrive2 (via zero-dep gRPC-Web)."""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .grpc_web import CD2GrpcWebClient
from .models import (
    BackupStatusData,
    MountPointData,
    RuntimeInfoData,
    UploadFileData,
    current_timestamp,
)


@dataclass
class MonitorConfig:
    check_connectivity: bool = True
    check_mounts: bool = True
    check_uploads: bool = True
    check_backups: bool = True
    alert_cooldown_minutes: int = 60
    connectivity_fail_threshold: int = 2
    max_upload_pages: int = 5
    upload_page_size: int = 50


@dataclass
class HealthCheckReport:
    checked_at: str
    online: bool = False
    error_message: str = ""
    runtime_info: Optional[RuntimeInfoData] = None
    mount_total: int = 0
    mount_online: int = 0
    mount_offline: List[MountPointData] = field(default_factory=list)
    upload_total: int = 0
    upload_error_count: int = 0
    upload_errors: List[UploadFileData] = field(default_factory=list)
    backup_total: int = 0
    backup_error_count: int = 0
    backup_issues: List[Dict[str, Any]] = field(default_factory=list)
    new_alerts: List[Dict[str, Any]] = field(default_factory=list)
    recoveries: List[Dict[str, Any]] = field(default_factory=list)
    updated_state: Dict[str, Any] = field(default_factory=dict)

    @property
    def issue_count(self) -> int:
        cnt = len(self.mount_offline) + self.upload_error_count + self.backup_error_count
        if not self.online:
            cnt += 1
        return cnt

    def summary_dict(self) -> Dict[str, Any]:
        return {
            "checked_at": self.checked_at,
            "online": self.online,
            "error_message": self.error_message,
            "product_version": self.runtime_info.product_version if self.runtime_info else "",
            "cloud_api_version": self.runtime_info.cloud_api_version if self.runtime_info else "",
            "os_info": self.runtime_info.os_info if self.runtime_info else "",
            "mount_total": self.mount_total,
            "mount_online": self.mount_online,
            "mount_offline": [m.to_dict() for m in self.mount_offline],
            "upload_total": self.upload_total,
            "upload_error_count": self.upload_error_count,
            "upload_errors": [u.to_dict() for u in self.upload_errors[:20]],
            "backup_total": self.backup_total,
            "backup_error_count": self.backup_error_count,
            "backup_issues": self.backup_issues[:20],
            "issue_count": self.issue_count,
        }


class CD2HealthMonitor:
    """Runs active health checks with edge-triggered alerting and cooldown suppression."""

    def __init__(self, client: CD2GrpcWebClient, cfg: MonitorConfig) -> None:
        self._client = client
        self._cfg = cfg

    def run(
        self,
        prev_state: Optional[Dict[str, Any]] = None,
        now_ts: Optional[float] = None,
    ) -> HealthCheckReport:
        now = time.time() if now_ts is None else float(now_ts)
        cooldown_secs = max(1, int(self._cfg.alert_cooldown_minutes)) * 60
        fail_threshold = max(1, int(self._cfg.connectivity_fail_threshold))

        prev = dict(prev_state or {})
        prev_active: Dict[str, Dict[str, Any]] = dict(prev.get("active_alerts") or {})
        prev_fail_streak = int(prev.get("connectivity_fail_streak") or 0)

        report = HealthCheckReport(checked_at=current_timestamp())
        current_issues: Dict[str, Dict[str, Any]] = {}

        # 1. Connectivity check
        if self._cfg.check_connectivity or self._cfg.check_mounts or self._cfg.check_uploads or self._cfg.check_backups:
            try:
                report.runtime_info = self._client.get_runtime_info()
                report.online = True
                fail_streak = 0
            except Exception as exc:
                report.online = False
                report.error_message = str(exc)
                fail_streak = prev_fail_streak + 1
                if self._cfg.check_connectivity and fail_streak >= fail_threshold:
                    current_issues["connectivity"] = {
                        "fingerprint": "connectivity",
                        "kind": "connectivity",
                        "title": "CD2 服务连接异常",
                        "detail": f"连续 {fail_streak} 次探测失败：{report.error_message}",
                        "level": "error",
                        "notify_recovery": True,
                    }
        else:
            fail_streak = 0

        if not report.online:
            next_active, new_alerts, recoveries = self._reconcile_alerts(
                prev_active=prev_active,
                current_issues=current_issues,
                now=now,
                cooldown_secs=cooldown_secs,
                keep_prefixes=("mount:", "upload:", "backup:") if fail_streak < fail_threshold else (),
            )
            # Keep non-connectivity alert history intact while CD2 is unreachable so recovery isn't falsely fired
            if fail_streak >= fail_threshold:
                for k, v in prev_active.items():
                    if k != "connectivity" and k not in next_active:
                        next_active[k] = v
                recoveries = [r for r in recoveries if r.get("kind") == "connectivity"]
            report.new_alerts = new_alerts
            report.recoveries = recoveries
            report.updated_state = {
                "connectivity_fail_streak": fail_streak,
                "active_alerts": next_active,
                "last_summary": report.summary_dict(),
            }
            return report

        # 2. Mount points check
        if self._cfg.check_mounts:
            try:
                mounts = self._client.get_mount_points()
                report.mount_total = len(mounts)
                for mp in mounts:
                    if mp.is_mounted:
                        report.mount_online += 1
                    elif mp.auto_mount:
                        report.mount_offline.append(mp)
                        fp = f"mount:{mp.mount_point}"
                        reason = f"（{mp.fail_reason}）" if mp.fail_reason else ""
                        current_issues[fp] = {
                            "fingerprint": fp,
                            "kind": "mount",
                            "title": f"挂载点掉线：{mp.mount_point}",
                            "detail": f"{mp.mount_point} 未挂载{reason}，源目录：{mp.source_dir or '-'}",
                            "level": "error",
                            "notify_recovery": True,
                        }
            except Exception as exc:
                fp = "mount:_probe_error"
                current_issues[fp] = {
                    "fingerprint": fp,
                    "kind": "mount",
                    "title": "挂载点探测失败",
                    "detail": str(exc),
                    "level": "warning",
                    "notify_recovery": False,
                }

        # 3. Upload errors check (paginated from pageNumber=0, no getAll=true)
        if self._cfg.check_uploads:
            try:
                err_items: List[UploadFileData] = []
                total_uploads = 0
                page_size = max(1, int(self._cfg.upload_page_size))
                max_pages = max(1, int(self._cfg.max_upload_pages))
                for page in range(max_pages):
                    total_uploads, items = self._client.get_upload_file_list(
                        items_per_page=page_size,
                        page_number=page,
                    )
                    for item in items:
                        if item.is_error:
                            err_items.append(item)
                    if not items or (page + 1) * page_size >= total_uploads:
                        break
                report.upload_total = total_uploads
                report.upload_errors = err_items
                report.upload_error_count = len(err_items)
                for item in err_items:
                    fp = f"upload:{item.key or item.dest_path}"
                    msg = item.error_message or item.status or "上传失败"
                    current_issues[fp] = {
                        "fingerprint": fp,
                        "kind": "upload",
                        "title": f"上传失败：{item.dest_path or item.key}",
                        "detail": f"{item.dest_path or item.key} | {msg}",
                        "level": "error",
                        "notify_recovery": False,
                    }
            except Exception as exc:
                fp = "upload:_probe_error"
                current_issues[fp] = {
                    "fingerprint": fp,
                    "kind": "upload",
                    "title": "上传列表探测失败",
                    "detail": str(exc),
                    "level": "warning",
                    "notify_recovery": False,
                }

        # 4. Backup tasks check
        if self._cfg.check_backups:
            try:
                backups = self._client.backup_get_all()
                report.backup_total = len(backups)
                for task in backups:
                    issue = _inspect_backup_task(task)
                    if issue is not None:
                        report.backup_issues.append(issue)
                        fp = issue["fingerprint"]
                        current_issues[fp] = {
                            "fingerprint": fp,
                            "kind": "backup",
                            "title": f"备份异常：{task.source_path}",
                            "detail": issue["detail"],
                            "level": "error",
                            "notify_recovery": True,
                        }
                report.backup_error_count = len(report.backup_issues)
            except Exception as exc:
                fp = "backup:_probe_error"
                current_issues[fp] = {
                    "fingerprint": fp,
                    "kind": "backup",
                    "title": "备份任务探测失败",
                    "detail": str(exc),
                    "level": "warning",
                    "notify_recovery": False,
                }

        next_active, new_alerts, recoveries = self._reconcile_alerts(
            prev_active=prev_active,
            current_issues=current_issues,
            now=now,
            cooldown_secs=cooldown_secs,
        )
        report.new_alerts = new_alerts
        report.recoveries = recoveries
        report.updated_state = {
            "connectivity_fail_streak": fail_streak,
            "active_alerts": next_active,
            "last_summary": report.summary_dict(),
        }
        return report

    @staticmethod
    def _reconcile_alerts(
        prev_active: Dict[str, Dict[str, Any]],
        current_issues: Dict[str, Dict[str, Any]],
        now: float,
        cooldown_secs: int,
        keep_prefixes: tuple = (),
    ):
        next_active: Dict[str, Dict[str, Any]] = {}
        new_alerts: List[Dict[str, Any]] = []
        recoveries: List[Dict[str, Any]] = []

        for fp, issue in current_issues.items():
            prev_entry = prev_active.get(fp)
            last_alerted = float(prev_entry.get("last_alerted_at") or 0) if isinstance(prev_entry, dict) else 0.0
            if prev_entry is None or (now - last_alerted) >= cooldown_secs:
                alert_item = dict(issue)
                alert_item["last_alerted_at"] = now
                alert_item["is_repeat"] = prev_entry is not None
                new_alerts.append(alert_item)
                next_active[fp] = {
                    "kind": issue["kind"],
                    "title": issue["title"],
                    "detail": issue["detail"],
                    "notify_recovery": bool(issue.get("notify_recovery", True)),
                    "last_alerted_at": now,
                }
            else:
                next_active[fp] = dict(prev_entry)

        for fp, old_entry in prev_active.items():
            if fp in current_issues:
                continue
            if keep_prefixes and fp.startswith(keep_prefixes):
                next_active[fp] = dict(old_entry)
                continue
            if isinstance(old_entry, dict) and old_entry.get("notify_recovery", True):
                recoveries.append(
                    {
                        "fingerprint": fp,
                        "kind": old_entry.get("kind", "health"),
                        "title": f"已恢复：{old_entry.get('title', fp)}",
                        "detail": old_entry.get("detail", ""),
                    }
                )

        return next_active, new_alerts, recoveries


def _inspect_backup_task(task: BackupStatusData) -> Optional[Dict[str, Any]]:
    if not task.is_enabled:
        return None
    reasons: List[str] = []
    latest_err_ts = 0
    if task.status == 2:
        reasons.append(f"任务状态 Error（{task.status_message or '无详情'}）")
    if task.watcher_status == 2:
        reasons.append(f"实时监听 WatcherError（{task.watcher_status_message or '无详情'}）")
    if task.errors:
        latest = max(task.errors, key=lambda e: int(e.timestamp_utc or 0))
        latest_err_ts = int(latest.timestamp_utc or 0)
        if latest.message:
            ts_part = f" [{latest.timestamp_local}]" if latest.timestamp_local else ""
            reasons.append(f"错误：{latest.message}{ts_part}")
    if not reasons:
        return None
    fp = f"backup:{task.source_path}:{task.status}:{task.watcher_status}:{latest_err_ts}"
    return {
        "fingerprint": fp,
        "source_path": task.source_path,
        "status": task.status_name,
        "watcher_status": task.watcher_status_name,
        "error_count": len(task.errors),
        "detail": "；".join(reasons),
    }
