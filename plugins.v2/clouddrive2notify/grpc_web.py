"""Zero-dependency pure-Python Protobuf wire codec & CloudDrive2 gRPC-Web client.

CloudDrive2 natively serves `application/grpc-web+proto` over HTTP/1.1 on the same
port as its Web UI / gRPC endpoint (default 19798), allowing MoviePilot plugins to
call CloudDrive2 management RPCs without `grpcio` or compiled protobuf binaries.
"""
from __future__ import annotations

import struct
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

try:
    import requests
except ImportError:  # pragma: no cover - stdlib fallback for minimal environments
    requests = None  # type: ignore[assignment]

from .models import (
    BackupStatusData,
    BackupTaskErrorData,
    MountPointData,
    RuntimeInfoData,
    UploadFileData,
    WebhookInfoData,
)

SERVICE_PREFIX = "/clouddrive.CloudDriveFileSrv/"


class CD2GrpcError(RuntimeError):
    """Raised when CloudDrive2 returns a non-zero gRPC status or malformed frame."""

    def __init__(self, code: int, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(f"gRPC error {code}: {message}")


# ---------------------------------------------------------------------------
# Minimal Protobuf wire codec (stdlib only)
# ---------------------------------------------------------------------------
def encode_varint(value: int) -> bytes:
    if value < 0:
        value &= (1 << 64) - 1
    out = bytearray()
    while True:
        chunk = value & 0x7F
        value >>= 7
        if value:
            out.append(chunk | 0x80)
        else:
            out.append(chunk)
            break
    return bytes(out)


def encode_field_varint(field_num: int, value: int) -> bytes:
    tag = (field_num << 3) | 0
    return encode_varint(tag) + encode_varint(value)


def encode_field_bool(field_num: int, value: bool) -> bytes:
    return encode_field_varint(field_num, 1 if value else 0)


def encode_field_bytes(field_num: int, value: bytes) -> bytes:
    tag = (field_num << 3) | 2
    return encode_varint(tag) + encode_varint(len(value)) + value


def encode_field_string(field_num: int, value: str) -> bytes:
    return encode_field_bytes(field_num, str(value or "").encode("utf-8"))


def _decode_varint(data: bytes, offset: int) -> Tuple[int, int]:
    result = 0
    shift = 0
    length = len(data)
    while offset < length:
        byte = data[offset]
        offset += 1
        result |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return result, offset
        shift += 7
        if shift > 64:
            raise ValueError("Invalid protobuf varint (too long)")
    raise ValueError("Truncated protobuf varint")


def decode_fields(data: bytes) -> Dict[int, List[Tuple[int, Any]]]:
    """Decode protobuf wire bytes into `{field_number: [(wire_type, value), ...]}`."""
    fields: Dict[int, List[Tuple[int, Any]]] = defaultdict(list)
    offset = 0
    length = len(data)
    while offset < length:
        tag, offset = _decode_varint(data, offset)
        field_num = tag >> 3
        wire_type = tag & 0x07
        if field_num == 0:
            raise ValueError("Invalid protobuf field number 0")
        if wire_type == 0:
            val, offset = _decode_varint(data, offset)
            fields[field_num].append((0, val))
        elif wire_type == 1:
            if offset + 8 > length:
                raise ValueError("Truncated 64-bit protobuf field")
            val = data[offset : offset + 8]
            offset += 8
            fields[field_num].append((1, val))
        elif wire_type == 2:
            size, offset = _decode_varint(data, offset)
            if offset + size > length:
                raise ValueError("Truncated length-delimited protobuf field")
            val = data[offset : offset + size]
            offset += size
            fields[field_num].append((2, val))
        elif wire_type == 5:
            if offset + 4 > length:
                raise ValueError("Truncated 32-bit protobuf field")
            val = data[offset : offset + 4]
            offset += 4
            fields[field_num].append((5, val))
        else:
            raise ValueError(f"Unsupported protobuf wire type {wire_type}")
    return dict(fields)


def _first_str(fields: Dict[int, List[Tuple[int, Any]]], num: int, default: str = "") -> str:
    for wt, val in fields.get(num, []):
        if wt == 2 and isinstance(val, (bytes, bytearray)):
            return bytes(val).decode("utf-8", errors="replace")
    return default


def _first_int(fields: Dict[int, List[Tuple[int, Any]]], num: int, default: int = 0) -> int:
    for wt, val in fields.get(num, []):
        if wt == 0 and isinstance(val, int):
            return val
    return default


def _first_bool(fields: Dict[int, List[Tuple[int, Any]]], num: int, default: bool = False) -> bool:
    for wt, val in fields.get(num, []):
        if wt == 0 and isinstance(val, int):
            return val != 0
    return default


def _first_bytes(fields: Dict[int, List[Tuple[int, Any]]], num: int) -> bytes:
    for wt, val in fields.get(num, []):
        if wt == 2 and isinstance(val, (bytes, bytearray)):
            return bytes(val)
    return b""


def _all_bytes(fields: Dict[int, List[Tuple[int, Any]]], num: int) -> List[bytes]:
    return [bytes(val) for wt, val in fields.get(num, []) if wt == 2 and isinstance(val, (bytes, bytearray))]


def _format_utc_ts(seconds: Optional[int]) -> str:
    if seconds is None or seconds <= 0:
        return ""
    try:
        return datetime.fromtimestamp(seconds).strftime("%Y-%m-%d %H:%M:%S")
    except (OSError, OverflowError, ValueError):
        return ""


# ---------------------------------------------------------------------------
# gRPC-Web frame helpers
# ---------------------------------------------------------------------------
def frame_grpc_web_request(payload: bytes) -> bytes:
    return b"\x00" + struct.pack(">I", len(payload)) + payload


def parse_grpc_web_response(raw: bytes, headers: Optional[Dict[str, str]] = None) -> bytes:
    """Parse gRPC-Web response frames and raise CD2GrpcError on non-zero grpc-status."""
    data_chunks: List[bytes] = []
    trailers: Dict[str, str] = {}

    offset = 0
    total = len(raw)
    while offset < total:
        if offset + 5 > total:
            raise CD2GrpcError(-1, "Malformed gRPC-Web frame header")
        flag = raw[offset]
        length = struct.unpack(">I", raw[offset + 1 : offset + 5])[0]
        offset += 5
        if offset + length > total:
            raise CD2GrpcError(-1, "Truncated gRPC-Web frame body")
        chunk = raw[offset : offset + length]
        offset += length
        if flag & 0x80:
            text = chunk.decode("utf-8", errors="replace")
            for line in text.splitlines():
                if ":" in line:
                    k, v = line.split(":", 1)
                    trailers[k.strip().lower()] = v.strip()
        else:
            data_chunks.append(chunk)

    status_str = trailers.get("grpc-status")
    msg_str = trailers.get("grpc-message", "")
    if status_str is None and headers:
        lower_hdrs = {k.lower(): v for k, v in headers.items()}
        status_str = lower_hdrs.get("grpc-status")
        msg_str = lower_hdrs.get("grpc-message", msg_str)

    if status_str is not None:
        try:
            status_code = int(status_str)
        except ValueError:
            status_code = -1
        if status_code != 0:
            decoded_msg = urllib.parse.unquote(msg_str) if msg_str else "unknown error"
            raise CD2GrpcError(status_code, decoded_msg)

    return b"".join(data_chunks)


# ---------------------------------------------------------------------------
# CloudDrive2 webhook TOML renderer
# ---------------------------------------------------------------------------
def render_webhook_toml(
    mp_base_url: str,
    apikey: str,
    enable_file_watcher: bool = True,
    enable_mount_watcher: bool = True,
    time_format: str = "local:%Y-%m-%d %H:%M:%S",
    plugin_id: str = "CloudDrive2Notify",
) -> str:
    """Render a CloudDrive2-compatible `webhook.toml` pointing to this MoviePilot plugin."""
    base = str(mp_base_url or "http://192.168.1.100:3000").strip().rstrip("/")
    token = urllib.parse.quote(str(apikey or "YOUR_API_TOKEN").strip(), safe="")
    tf = str(time_format or "local:%Y-%m-%d %H:%M:%S").strip()
    file_enabled = "true" if enable_file_watcher else "false"
    mount_enabled = "true" if enable_mount_watcher else "false"
    return f'''# CloudDrive2 Webhook -> MoviePilot {plugin_id}
[global_params]
base_url = "{base}"
enabled = true
time_format = "{tf}"

[global_params.default_headers]
content-type = "application/json"

[file_system_watcher]
url = "{{base_url}}/api/v1/plugin/{plugin_id}/file_notify?apikey={token}"
method = "POST"
enabled = {file_enabled}
body = \'\'\'
{{
  "device_name": "{{device_name}}",
  "user_name": "{{user_name}}",
  "version": "{{version}}",
  "event_category": "{{event_category}}",
  "event_name": "{{event_name}}",
  "event_time": "{{event_time}}",
  "send_time": "{{send_time}}",
  "data": [
    {{
      "action": "{{action}}",
      "is_dir": "{{is_dir}}",
      "source_file": "{{source_file}}",
      "destination_file": "{{destination_file}}"
    }}
  ]
}}
\'\'\'

[mount_point_watcher]
url = "{{base_url}}/api/v1/plugin/{plugin_id}/mount_notify?apikey={token}"
method = "POST"
enabled = {mount_enabled}
body = \'\'\'
{{
  "device_name": "{{device_name}}",
  "user_name": "{{user_name}}",
  "version": "{{version}}",
  "event_category": "{{event_category}}",
  "event_name": "{{event_name}}",
  "event_time": "{{event_time}}",
  "send_time": "{{send_time}}",
  "data": [
    {{
      "action": "{{action}}",
      "mount_point": "{{mount_point}}",
      "status": "{{status}}",
      "reason": "{{reason}}"
    }}
  ]
}}
\'\'\'
'''


def _normalize_webhook_name(name: str) -> str:
    raw = str(name or "").strip()
    if raw.lower().endswith(".toml"):
        return raw[:-5]
    return raw


# ---------------------------------------------------------------------------
# CloudDrive2 gRPC-Web client
# ---------------------------------------------------------------------------
class CD2GrpcWebClient:
    """Minimal gRPC-Web client for CloudDrive2 management RPCs."""

    def __init__(
        self,
        base_url: str,
        api_token: str = "",
        timeout: int = 12,
        proxy: str = "",
        session: Optional[Any] = None,
    ) -> None:
        self.base_url = str(base_url or "").strip().rstrip("/")
        self.api_token = str(api_token or "").strip()
        self.timeout = max(3, int(timeout))
        self.proxy = str(proxy or "").strip()
        if session is not None:
            self._session = session
        elif requests is not None:
            self._session = requests.Session()
            self._session.trust_env = False
        else:
            self._session = None

    def _call(self, method: str, payload: bytes = b"") -> bytes:
        if not self.base_url:
            raise CD2GrpcError(-1, "CD2 服务地址未配置")
        url = f"{self.base_url}{SERVICE_PREFIX}{method}"
        headers = {
            "Content-Type": "application/grpc-web+proto",
            "Accept": "application/grpc-web+proto",
            "X-Grpc-Web": "1",
        }
        if self.api_token:
            headers["Authorization"] = f"Bearer {self.api_token}"
        body = frame_grpc_web_request(payload)

        if self._session is not None:
            proxies = {"http": self.proxy, "https": self.proxy} if self.proxy else None
            resp = self._session.post(
                url,
                data=body,
                headers=headers,
                timeout=self.timeout,
                proxies=proxies,
            )
            if resp.status_code != 200:
                raise CD2GrpcError(resp.status_code, f"HTTP {resp.status_code} calling {method}")
            return parse_grpc_web_response(resp.content, dict(resp.headers))

        # Stdlib urllib fallback (no proxy inheritance unless explicitly configured)
        handlers: List[Any] = []
        if self.proxy:
            handlers.append(urllib.request.ProxyHandler({"http": self.proxy, "https": self.proxy}))
        else:
            handlers.append(urllib.request.ProxyHandler({}))
        opener = urllib.request.build_opener(*handlers)
        req = urllib.request.Request(url, data=body, headers=headers, method="POST")
        try:
            with opener.open(req, timeout=self.timeout) as resp:
                status = getattr(resp, "status", 200)
                if status != 200:
                    raise CD2GrpcError(status, f"HTTP {status} calling {method}")
                return parse_grpc_web_response(resp.read(), dict(resp.headers))
        except urllib.error.HTTPError as exc:
            raise CD2GrpcError(exc.code, f"HTTP {exc.code} calling {method}") from exc

    # --- Runtime ---
    def get_runtime_info(self) -> RuntimeInfoData:
        raw = self._call("GetRuntimeInfo", b"")
        f = decode_fields(raw)
        return RuntimeInfoData(
            product_name=_first_str(f, 1),
            product_version=_first_str(f, 2),
            cloud_api_version=_first_str(f, 3),
            os_info=_first_str(f, 4),
        )

    # --- Webhooks ---
    def get_webhook_configs(self) -> List[WebhookInfoData]:
        raw = self._call("GetWebhookConfigs", b"")
        f = decode_fields(raw)
        results: List[WebhookInfoData] = []
        for entry_bytes in _all_bytes(f, 1):
            ef = decode_fields(entry_bytes)
            results.append(
                WebhookInfoData(
                    file_name=_first_str(ef, 1),
                    content=_first_str(ef, 2),
                    is_valid=_first_bool(ef, 3, False),
                )
            )
        return results

    def add_webhook_config(self, file_name: str, content: str) -> None:
        payload = encode_field_string(1, file_name) + encode_field_string(2, content)
        self._call("AddWebhookConfig", payload)

    def change_webhook_config(self, file_name: str, content: str) -> None:
        payload = encode_field_string(1, file_name) + encode_field_string(2, content)
        self._call("ChangeWebhookConfig", payload)

    def sync_webhook_config(
        self,
        file_name: str,
        content: str,
    ) -> Tuple[bool, str, Optional[WebhookInfoData]]:
        """Create or update a CD2 webhook TOML via gRPC-Web and verify readback."""
        target = str(file_name or "webhook.toml").strip() or "webhook.toml"
        if not target.lower().endswith(".toml"):
            target = f"{target}.toml"
        target_stem = _normalize_webhook_name(target)

        existing = self.get_webhook_configs()
        exists = any(_normalize_webhook_name(w.file_name) == target_stem for w in existing)
        if exists:
            self.change_webhook_config(target, content)
            action_label = "更新"
        else:
            self.add_webhook_config(target, content)
            action_label = "新增"

        verify_list = self.get_webhook_configs()
        matched = next((w for w in verify_list if _normalize_webhook_name(w.file_name) == target_stem), None)
        if matched is None:
            return False, f"已{action_label} {target}，但回读列表未找到该配置", None
        if not matched.is_valid:
            return False, f"已{action_label} {target}，但 CD2 校验返回 isValid=false", matched
        return True, f"已成功{action_label}并校验 {target}（isValid=true，免重启即刻生效）", matched

    # --- Mount points ---
    def get_mount_points(self) -> List[MountPointData]:
        raw = self._call("GetMountPoints", b"")
        f = decode_fields(raw)
        points: List[MountPointData] = []
        for entry_bytes in _all_bytes(f, 1):
            ef = decode_fields(entry_bytes)
            points.append(
                MountPointData(
                    mount_point=_first_str(ef, 1),
                    source_dir=_first_str(ef, 2),
                    local_mount=_first_bool(ef, 3, False),
                    read_only=_first_bool(ef, 4, False),
                    auto_mount=_first_bool(ef, 5, False),
                    is_mounted=_first_bool(ef, 9, False),
                    fail_reason=_first_str(ef, 10),
                )
            )
        return points

    # --- Upload queue (strictly paginated from pageNumber=0, never getAll=true) ---
    def get_upload_file_list(
        self,
        items_per_page: int = 50,
        page_number: int = 0,
        status_filter: Optional[int] = None,
    ) -> Tuple[int, List[UploadFileData]]:
        payload = (
            encode_field_varint(2, max(1, int(items_per_page)))
            + encode_field_varint(3, max(0, int(page_number)))
        )
        if status_filter is not None:
            payload += encode_field_varint(5, int(status_filter))
        raw = self._call("GetUploadFileList", payload)
        f = decode_fields(raw)
        total_count = _first_int(f, 1, 0)
        items: List[UploadFileData] = []
        for entry_bytes in _all_bytes(f, 2):
            ef = decode_fields(entry_bytes)
            items.append(
                UploadFileData(
                    key=_first_str(ef, 1),
                    dest_path=_first_str(ef, 2),
                    size=_first_int(ef, 3, 0),
                    transferred_bytes=_first_int(ef, 4, 0),
                    status=_first_str(ef, 5),
                    error_message=_first_str(ef, 6),
                    operator_type=_first_int(ef, 7, 0),
                    status_enum=_first_int(ef, 8, 0),
                )
            )
        return total_count, items

    # --- Backup tasks ---
    def backup_get_all(self) -> List[BackupStatusData]:
        raw = self._call("BackupGetAll", b"")
        f = decode_fields(raw)
        tasks: List[BackupStatusData] = []
        for entry_bytes in _all_bytes(f, 1):
            ef = decode_fields(entry_bytes)
            backup_bytes = _first_bytes(ef, 1)
            bf = decode_fields(backup_bytes) if backup_bytes else {}
            errors: List[BackupTaskErrorData] = []
            for err_bytes in _all_bytes(ef, 7):
                errf = decode_fields(err_bytes)
                ts_bytes = _first_bytes(errf, 1)
                ts_sec: Optional[int] = None
                if ts_bytes:
                    tsf = decode_fields(ts_bytes)
                    sec_val = _first_int(tsf, 1, 0)
                    ts_sec = sec_val if sec_val > 0 else None
                errors.append(
                    BackupTaskErrorData(
                        timestamp_utc=ts_sec,
                        timestamp_local=_format_utc_ts(ts_sec),
                        message=_first_str(errf, 2),
                    )
                )
            tasks.append(
                BackupStatusData(
                    source_path=_first_str(bf, 1),
                    is_enabled=_first_bool(bf, 6, False),
                    file_system_watch_enabled=_first_bool(bf, 7, False),
                    status=_first_int(ef, 2, 0),
                    status_message=_first_str(ef, 3),
                    watcher_status=_first_int(ef, 4, 0),
                    watcher_status_message=_first_str(ef, 5),
                    errors=errors,
                )
            )
        return tasks
