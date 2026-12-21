"""Edge-triggered proactive health monitor for CloudDrive2 (via zero-dep gRPC-Web)."""
from __future__ import annotations

import posixpath
import re
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .grpc_web import CD2GrpcWebClient
from .models import (
    BackupStatusData,
    MountPointData,
    RuntimeInfoData,
    UploadFileData,
    current_timestamp,
)

# Historical backup errors older than this on initial baseline scan are recorded as watermark only
INITIAL_BACKUP_ERROR_STALE_SECONDS = 3600

# Matches Rust Debug CloudApiError struct:
# CloudApiError(CloudApiError { api_name: "cloudopen", api_user: "999999", code: "770004", message: "..." })
_CLOUD_API_STRUCT_RE = re.compile(
    r'CloudApiError\s*\{\s*api_name:\s*"([^"]+)"[^}]*?\bcode:\s*"([^"]+)"[^}]*?\bmessage:\s*"([^"]+)"',
    re.S,
)
# Matches upload error format:
# api error Cloud cloudopen(999999) api error: code: 770004, message: ...
_CLOUD_API_TEXT_RE = re.compile(
    r'Cloud\s+([A-Za-z0-9_.-]+)\([^)]*\)\s*(?:api\s+error:?\s*)?code:\s*([^,\s]+)\s*,\s*message:\s*(.+)',
    re.I,
)
_BACKUP_PREFIX_RE = re.compile(r'^backup_to:\s*(?:create\s+dest\s+path\s+"[^"]*"\s+failed:\s*)?', re.I)


def humanize_cd2_error(raw: str, max_len: int = 80) -> str:
    """Distill verbose CloudDrive2/Rust error strings into concise human-readable text without leaking IDs."""
    text = re.sub(r"\s+", " ", str(raw or "")).strip()
    if not text:
        return "未知错误"

    m_struct = _CLOUD_API_STRUCT_RE.search(text)
    if m_struct:
        api_name, code, msg = m_struct.group(1).strip(), m_struct.group(2).strip(), m_struct.group(3).strip()
        clean = f"{api_name} ({code}) {msg}"
    else:
        m_text = _CLOUD_API_TEXT_RE.search(text)
        if m_text:
            api_name, code, msg = m_text.group(1).strip(), m_text.group(2).strip(), m_text.group(3).strip()
            clean = f"{api_name} ({code}) {msg}"
        else:
            clean = _BACKUP_PREFIX_RE.sub("", text).strip()
            clean = re.sub(r"^api\s+error\s+", "", clean, flags=re.I).strip()

    if len(clean) > max_len:
        return clean[: max_len - 1].rstrip() + "…"
    return clean


def short_display_name(path: str, max_len: int = 46) -> str:
    """Return compact basename (keeping head + tail/ext when overly long) for readable mobile alerts."""
    raw = str(path or "").strip().rstrip("/")
    if not raw:
        return "未知目标"
    name = posixpath.basename(raw) or raw
    if len(name) <= max_len:
        return name
    stem, ext = posixpath.splitext(name)
    tail_budget = min(14, len(ext) + 8)
    head_budget = max(12, max_len - tail_budget - 1)
    if len(stem) > head_budget:
        tail_part = name[-(max_len - head_budget - 1) :]
        return f"{name[:head_budget]}…{tail_part}"
    return name[: max_len - 1] + "…"


def _short_occurred_time(timestamp_local: str) -> str:
    text = str(timestamp_local or "").strip()
    # "YYYY-MM-DD HH:MM:SS" -> "MM-DD HH:MM"
    if len(text) >= 16 and text[4:5] == "-" and text[10:11] == " ":
        return text[5:16]
    return text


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
        backup_watermarks: Dict[str, int] = {
            str(k): int(v)
            for k, v in dict(prev.get("backup_error_watermarks") or {}).items()
            if str(k) and isinstance(v, (int, float))
        }

        report = HealthCheckReport(checked_at=current_timestamp())
        current_issues: Dict[str, Dict[str, Any]] = {}
        one_shot_alerts: List[Dict[str, Any]] = []

        # 1. Connectivity check
        if self._cfg.check_connectivity or self._cfg.check_mounts or self._cfg.check_uploads or self._cfg.check_backups:
            try:
                report.runtime_info = self._client.get_runtime_info()
                report.online = True
                fail_streak = 0
            except Exception as exc:
                report.online = False
                report.error_message = humanize_cd2_error(str(exc))
                fail_streak = prev_fail_streak + 1
                if self._cfg.check_connectivity and fail_streak >= fail_threshold:
                    current_issues["connectivity"] = {
                        "fingerprint": "connectivity",
                        "kind": "connectivity",
                        "target": f"连续 {fail_streak} 次探测失败",
                        "full_path": "",
                        "reason": report.error_message,
                        "occurred_at": "",
                        "title": "服务离线",
                        "detail": report.error_message,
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
                keep_prefixes=("mount:", "upload:", "backup:", "backup_state:") if fail_streak < fail_threshold else (),
            )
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
                "backup_error_watermarks": backup_watermarks,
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
                        reason = humanize_cd2_error(mp.fail_reason) if mp.fail_reason else "未挂载"
                        current_issues[fp] = {
                            "fingerprint": fp,
                            "kind": "mount",
                            "target": mp.mount_point,
                            "full_path": mp.mount_point,
                            "reason": reason,
                            "occurred_at": "",
                            "title": f"挂载掉线：{mp.mount_point}",
                            "detail": reason,
                            "level": "error",
                            "notify_recovery": True,
                        }
            except Exception as exc:
                fp = "mount:_probe_error"
                reason = humanize_cd2_error(str(exc))
                current_issues[fp] = {
                    "fingerprint": fp,
                    "kind": "mount",
                    "target": "挂载点探测",
                    "full_path": "",
                    "reason": reason,
                    "occurred_at": "",
                    "title": "挂载点探测失败",
                    "detail": reason,
                    "level": "warning",
                    "notify_recovery": False,
                }

        # 3. Upload errors check (paginated from pageNumber=0, never getAll=true)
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
                    full_path = item.dest_path or item.key
                    target = short_display_name(full_path)
                    reason = humanize_cd2_error(item.error_message or item.status or "上传失败")
                    fp = f"upload:{item.key or full_path}"
                    current_issues[fp] = {
                        "fingerprint": fp,
                        "kind": "upload",
                        "target": target,
                        "full_path": full_path,
                        "reason": reason,
                        "occurred_at": "",
                        "title": f"上传失败：{target}",
                        "detail": reason,
                        "level": "error",
                        "notify_recovery": False,
                    }
            except Exception as exc:
                fp = "upload:_probe_error"
                reason = humanize_cd2_error(str(exc))
                current_issues[fp] = {
                    "fingerprint": fp,
                    "kind": "upload",
                    "target": "上传队列探测",
                    "full_path": "",
                    "reason": reason,
                    "occurred_at": "",
                    "title": "上传列表探测失败",
                    "detail": reason,
                    "level": "warning",
                    "notify_recovery": False,
                }

        # 4. Backup tasks check (active Error/WatcherError + watermarked new TaskErrors)
        if self._cfg.check_backups:
            try:
                backups = self._client.backup_get_all()
                report.backup_total = len(backups)
                for task in backups:
                    prev_wm = backup_watermarks.get(task.source_path, 0)
                    state_issue, event_issue, new_wm = _inspect_backup_task(task, prev_wm, now)
                    if new_wm > prev_wm:
                        backup_watermarks[task.source_path] = new_wm
                    if state_issue is not None:
                        report.backup_issues.append(state_issue)
                        fp = state_issue["fingerprint"]
                        current_issues[fp] = {
                            "fingerprint": fp,
                            "kind": "backup",
                            "target": state_issue["target"],
                            "full_path": task.source_path,
                            "reason": state_issue["reason"],
                            "occurred_at": state_issue["occurred_at"],
                            "title": f"备份异常：{state_issue['target']}",
                            "detail": state_issue["reason"],
                            "level": "error",
                            "notify_recovery": True,
                        }
                    elif event_issue is not None:
                        # Newly occurred error on an otherwise Idle/Watching task:
                        # notify once and advance watermark (never hold in active_alerts to avoid zombie loops)
                        report.backup_issues.append(event_issue)
                        one_shot_alerts.append(
                            {
                                "fingerprint": event_issue["fingerprint"],
                                "kind": "backup",
                                "target": event_issue["target"],
                                "full_path": task.source_path,
                                "reason": event_issue["reason"],
                                "occurred_at": event_issue["occurred_at"],
                                "title": f"备份异常：{event_issue['target']}",
                                "detail": event_issue["reason"],
                                "level": "error",
                                "notify_recovery": False,
                                "is_repeat": False,
                            }
                        )
                report.backup_error_count = len(report.backup_issues)
            except Exception as exc:
                fp = "backup:_probe_error"
                reason = humanize_cd2_error(str(exc))
                current_issues[fp] = {
                    "fingerprint": fp,
                    "kind": "backup",
                    "target": "备份任务探测",
                    "full_path": "",
                    "reason": reason,
                    "occurred_at": "",
                    "title": "备份任务探测失败",
                    "detail": reason,
                    "level": "warning",
                    "notify_recovery": False,
                }

        next_active, new_alerts, recoveries = self._reconcile_alerts(
            prev_active=prev_active,
            current_issues=current_issues,
            now=now,
            cooldown_secs=cooldown_secs,
        )
        # Drop legacy zombie backup fingerprints from v1.0.0 without emitting misleading false recoveries
        recoveries = [
            r for r in recoveries
            if not _is_legacy_idle_backup_fp(str(r.get("fingerprint") or ""))
        ]

        report.new_alerts = new_alerts + one_shot_alerts
        report.recoveries = recoveries
        report.updated_state = {
            "connectivity_fail_streak": fail_streak,
            "active_alerts": next_active,
            "backup_error_watermarks": backup_watermarks,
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
                    "target": issue.get("target", ""),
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
                        "target": old_entry.get("target", ""),
                        "title": f"{old_entry.get('title', fp)} 已恢复",
                        "detail": old_entry.get("detail", ""),
                    }
                )

        return next_active, new_alerts, recoveries


def _is_legacy_idle_backup_fp(fp: str) -> bool:
    """Detect v1.0.0 backup:<source_path>:<status>:<watcher_status>:<ts> entries where neither status was Error(2)."""
    if not fp.startswith("backup:"):
        return False
    parts = fp.rsplit(":", 3)
    if len(parts) != 4:
        return False
    _, st_s, wst_s, _ts = parts
    return st_s != "2" and wst_s != "2"


def _inspect_backup_task(
    task: BackupStatusData,
    prev_watermark: int,
    now_ts: float,
) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]], int]:
    """Inspect a backup task.

    Returns `(active_state_issue, one_shot_new_error_issue, new_watermark)`.
    """
    if not task.is_enabled:
        return None, None, prev_watermark

    target = short_display_name(task.source_path, max_len=36)
    latest_err = max(task.errors, key=lambda e: int(e.timestamp_utc or 0)) if task.errors else None
    latest_ts = int(latest_err.timestamp_utc or 0) if latest_err else 0
    new_wm = max(prev_watermark, latest_ts)
    occurred_at = _short_occurred_time(latest_err.timestamp_local) if latest_err else ""

    # Case 1: Active task/watcher error state
    state_reasons: List[str] = []
    if task.status == 2:
        state_reasons.append(humanize_cd2_error(task.status_message) if task.status_message else "任务状态异常")
    if task.watcher_status == 2:
        state_reasons.append(
            f"监听异常：{humanize_cd2_error(task.watcher_status_message)}"
            if task.watcher_status_message
            else "实时监听异常"
        )
    if state_reasons:
        if latest_err and latest_err.message:
            err_clean = humanize_cd2_error(latest_err.message)
            if err_clean not in "；".join(state_reasons):
                state_reasons.append(err_clean)
        reason_str = "；".join(state_reasons)
        issue = {
            "fingerprint": f"backup_state:{task.source_path}",
            "source_path": task.source_path,
            "target": target,
            "status": task.status_name,
            "watcher_status": task.watcher_status_name,
            "error_count": len(task.errors),
            "reason": reason_str,
            "occurred_at": occurred_at,
            "detail": reason_str,
        }
        return issue, None, new_wm

    # Case 2: Task itself is healthy (Idle/Watching/Scanned/Finished) -> check only NEW errors
    if latest_err and latest_err.message and latest_ts > prev_watermark:
        # On first initialization (prev_watermark == 0), skip stale historical errors (>1h old)
        if prev_watermark == 0 and (now_ts - latest_ts) > INITIAL_BACKUP_ERROR_STALE_SECONDS:
            return None, None, new_wm
        reason_str = humanize_cd2_error(latest_err.message)
        issue = {
            "fingerprint": f"backup_event:{task.source_path}:{latest_ts}",
            "source_path": task.source_path,
            "target": target,
            "status": task.status_name,
            "watcher_status": task.watcher_status_name,
            "error_count": len(task.errors),
            "reason": reason_str,
            "occurred_at": occurred_at,
            "detail": reason_str,
        }
        return None, issue, new_wm

    return None, None, new_wm
