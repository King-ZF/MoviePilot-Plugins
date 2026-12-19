"""Data models for CloudDrive2Notify (Webhook payloads, normalized events, history, gRPC-Web responses)."""
from __future__ import annotations

import posixpath
from dataclasses import asdict, dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field

MAX_FIELD_LENGTH = 512
MAX_WEBHOOK_ITEMS = 200

ACTION_LABELS: Dict[str, str] = {
    "create": "新增",
    "modify": "修改",
    "delete": "删除",
    "move": "移动",
    "rename": "重命名",
    "move_rename": "移动并重命名",
    "mount": "挂载",
    "unmount": "卸载",
    "other": "其他",
}


def parse_bool_flag(value: Any) -> bool:
    """Parse boolean-like values sent by CloudDrive2 webhook templates."""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    text = str(value or "").strip().lower()
    return text in ("true", "1", "yes", "y", "on")


def clamp_str(value: Any, limit: int = MAX_FIELD_LENGTH) -> str:
    """Convert any value to a safe trimmed string with length cap."""
    text = str(value or "").strip()
    if len(text) > limit:
        return text[: limit - 1] + "…"
    return text


def normalize_posix_path(path: Any) -> str:
    """Normalize a CloudDrive2 virtual POSIX path without losing root semantics."""
    raw = clamp_str(path)
    if not raw:
        return ""
    raw = raw.replace("\\", "/")
    if raw.startswith("/"):
        norm = posixpath.normpath(raw)
        return "/" if norm == "." else norm
    norm = posixpath.normpath(raw)
    return "" if norm == "." else norm


def current_timestamp() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def extract_date_part(timestamp: str) -> str:
    text = str(timestamp or "").strip()
    if len(text) >= 10 and text[4:5] == "-" and text[7:8] == "-":
        return text[:10]
    return datetime.now().strftime("%Y-%m-%d")


# ---------------------------------------------------------------------------
# Pydantic webhook request models (compatible with FastAPI / MoviePilot v2 & v3)
# ---------------------------------------------------------------------------
class CD2FileChangeItem(BaseModel):
    action: Optional[str] = ""
    is_dir: Any = ""
    source_file: Optional[str] = ""
    destination_file: Optional[str] = ""


class CD2FileNotifyRequest(BaseModel):
    device_name: Optional[str] = ""
    user_name: Optional[str] = ""
    version: Optional[str] = ""
    event_category: Optional[str] = ""
    event_name: Optional[str] = ""
    event_time: Optional[str] = ""
    send_time: Optional[str] = ""
    data: List[CD2FileChangeItem] = Field(default_factory=list)


class CD2MountChangeItem(BaseModel):
    action: Optional[str] = ""
    mount_point: Optional[str] = ""
    status: Any = ""
    reason: Optional[str] = ""


class CD2MountNotifyRequest(BaseModel):
    device_name: Optional[str] = ""
    user_name: Optional[str] = ""
    version: Optional[str] = ""
    event_category: Optional[str] = ""
    event_name: Optional[str] = ""
    event_time: Optional[str] = ""
    send_time: Optional[str] = ""
    data: List[CD2MountChangeItem] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Internal normalized webhook models
# ---------------------------------------------------------------------------
@dataclass
class NormalizedFileEvent:
    action: str  # create | modify | delete | move | rename | move_rename | other
    is_dir: bool = False
    source_path: str = ""
    dest_path: str = ""
    event_time: str = ""

    @property
    def target_label(self) -> str:
        return "目录" if self.is_dir else "文件"

    @property
    def action_label(self) -> str:
        return ACTION_LABELS.get(self.action, "其他")

    @property
    def primary_path(self) -> str:
        return self.dest_path or self.source_path

    def format_detail(self, base_prefix: str = "") -> str:
        def _rel(p: str) -> str:
            if not p:
                return ""
            if base_prefix and base_prefix != "/" and p.startswith(base_prefix + "/"):
                return p[len(base_prefix) + 1 :]
            return p

        src = _rel(self.source_path)
        dst = _rel(self.dest_path)
        if self.action in ("move", "rename", "move_rename") and src and dst:
            return f"[{self.action_label}{self.target_label}] {src} → {dst}"
        return f"[{self.action_label}{self.target_label}] {dst or src or '未知路径'}"

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def normalize_file_item(item: CD2FileChangeItem, event_time: str = "") -> NormalizedFileEvent:
    """Normalize a raw CD2 file webhook entry into one of 6 canonical action types."""
    raw_action = clamp_str(item.action, 64).lower()
    is_dir = parse_bool_flag(item.is_dir)
    src = normalize_posix_path(item.source_file)
    dst = normalize_posix_path(item.destination_file)
    ts = clamp_str(event_time, 64) or current_timestamp()

    if raw_action == "create":
        action = "create"
    elif raw_action in ("modify", "update", "write"):
        action = "modify"
    elif raw_action in ("delete", "remove"):
        action = "delete"
    elif raw_action == "rename":
        if src and dst:
            src_dir, src_name = posixpath.split(src)
            dst_dir, dst_name = posixpath.split(dst)
            same_dir = src_dir == dst_dir
            same_name = src_name == dst_name
            if not same_dir and same_name:
                action = "move"
            elif same_dir and not same_name:
                action = "rename"
            elif not same_dir and not same_name:
                action = "move_rename"
            else:
                action = "rename"
        else:
            action = "rename"
    elif raw_action == "move":
        action = "move"
    else:
        action = "other"

    return NormalizedFileEvent(
        action=action,
        is_dir=is_dir,
        source_path=src,
        dest_path=dst,
        event_time=ts,
    )


@dataclass
class NormalizedMountEvent:
    action: str  # mount | unmount | other
    mount_point: str = ""
    status: str = ""
    reason: str = ""
    event_time: str = ""

    @property
    def action_label(self) -> str:
        return ACTION_LABELS.get(self.action, "挂载变更")

    @property
    def is_alert(self) -> bool:
        st = self.status.lower()
        if self.action == "unmount":
            return True
        if any(k in st for k in ("fail", "error", "disconnect", "offline", "unmount")):
            return True
        if self.reason and st not in ("ok", "success", "mounted", "true", ""):
            return True
        return False

    def format_detail(self) -> str:
        parts = [f"[{self.action_label}] {self.mount_point or '未知挂载点'}"]
        if self.status:
            parts.append(f"状态：{self.status}")
        if self.reason:
            parts.append(f"原因：{self.reason}")
        return " · ".join(parts)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def normalize_mount_item(item: CD2MountChangeItem, event_time: str = "") -> NormalizedMountEvent:
    raw_action = clamp_str(item.action, 64).lower()
    if "unmount" in raw_action:
        action = "unmount"
    elif "mount" in raw_action:
        action = "mount"
    else:
        action = "other"
    return NormalizedMountEvent(
        action=action,
        mount_point=normalize_posix_path(item.mount_point),
        status=clamp_str(item.status, 128),
        reason=clamp_str(item.reason, 256),
        event_time=clamp_str(event_time, 64) or current_timestamp(),
    )


@dataclass
class AggregatedFileBatch:
    events: List[NormalizedFileEvent] = field(default_factory=list)
    device_name: str = ""
    user_name: str = ""
    version: str = ""
    first_event_time: str = ""
    last_event_time: str = ""
    suppressed_noise_count: int = 0
    suppressed_duplicate_rename_count: int = 0
    suppressed_transient_count: int = 0
    truncated_count: int = 0

    @property
    def total_suppressed(self) -> int:
        return (
            self.suppressed_noise_count
            + self.suppressed_duplicate_rename_count
            + self.suppressed_transient_count
        )


@dataclass
class HistoryRecord:
    timestamp: str
    date: str
    category: str  # file | mount | health
    action_summary: str
    count: int
    suppressed_count: int
    title: str
    details: List[str] = field(default_factory=list)
    level: str = "info"  # info | success | warning | error

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def create(
        cls,
        category: str,
        action_summary: str,
        count: int,
        title: str,
        details: Optional[List[str]] = None,
        suppressed_count: int = 0,
        level: str = "info",
        timestamp: str = "",
    ) -> "HistoryRecord":
        ts = timestamp or current_timestamp()
        return cls(
            timestamp=ts,
            date=extract_date_part(ts),
            category=category,
            action_summary=action_summary,
            count=count,
            suppressed_count=suppressed_count,
            title=title,
            details=list(details or []),
            level=level,
        )


# ---------------------------------------------------------------------------
# gRPC-Web response models
# ---------------------------------------------------------------------------
@dataclass
class RuntimeInfoData:
    product_name: str = ""
    product_version: str = ""
    cloud_api_version: str = ""
    os_info: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class WebhookInfoData:
    file_name: str = ""
    content: str = ""
    is_valid: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class MountPointData:
    mount_point: str = ""
    source_dir: str = ""
    local_mount: bool = False
    read_only: bool = False
    auto_mount: bool = False
    is_mounted: bool = False
    fail_reason: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class UploadFileData:
    key: str = ""
    dest_path: str = ""
    size: int = 0
    transferred_bytes: int = 0
    status: str = ""
    error_message: str = ""
    operator_type: int = 0
    status_enum: int = 0

    @property
    def is_error(self) -> bool:
        if self.status_enum in (9, 10):  # Error = 9, FatalError = 10
            return True
        low = self.status.lower()
        return "error" in low or "fail" in low

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class BackupTaskErrorData:
    timestamp_utc: Optional[int] = None
    timestamp_local: str = ""
    message: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class BackupStatusData:
    source_path: str = ""
    is_enabled: bool = False
    file_system_watch_enabled: bool = False
    status: int = 0  # Idle=0 WalkingThrough=1 Error=2 Disabled=3 Scanned=4 Finished=5
    status_message: str = ""
    watcher_status: int = 0  # WatcherIdle=0 Watching=1 WatcherError=2 WatcherDisabled=3
    watcher_status_message: str = ""
    errors: List[BackupTaskErrorData] = field(default_factory=list)

    @property
    def status_name(self) -> str:
        return {
            0: "Idle",
            1: "WalkingThrough",
            2: "Error",
            3: "Disabled",
            4: "Scanned",
            5: "Finished",
        }.get(self.status, f"Unknown({self.status})")

    @property
    def watcher_status_name(self) -> str:
        return {
            0: "WatcherIdle",
            1: "Watching",
            2: "WatcherError",
            3: "WatcherDisabled",
        }.get(self.watcher_status, f"Unknown({self.watcher_status})")

    def to_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        d["status_name"] = self.status_name
        d["watcher_status_name"] = self.watcher_status_name
        return d
