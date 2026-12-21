"""Pure-stdlib WebDAV client for CloudDrive2 / 115 cloud operations.

Safety invariants:
- Never reads video bytes or mounts FUSE.
- delete_file() ALWAYS runs PROPFIND Depth:0 first and REFUSES to delete directories.
- move_file() uses Overwrite:F and verifies destination existence after MOVE.
"""
from __future__ import annotations

import base64
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime
from pathlib import PurePosixPath
from typing import Dict, List, Optional, Tuple


class WebDAVError(RuntimeError):
    """Raised when a WebDAV operation fails or violates a safety invariant."""


class WebDAVClient:
    """Minimal, retry-capable WebDAV client targeting CD2 / generic WebDAV servers."""

    def __init__(
        self,
        base_url: str,
        username: str = "",
        password: str = "",
        retries: int = 4,
        sleep_sec: float = 0.2,
        timeout: int = 90,
    ) -> None:
        self.base_url = (base_url or "").rstrip("/")
        self.retries = max(1, int(retries))
        self.sleep_sec = max(0.0, float(sleep_sec))
        self.timeout = max(5, int(timeout))
        self._auth = ""
        if username or password:
            token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
            self._auth = f"Basic {token}"

    def build_url(self, path: str) -> str:
        norm = "/" + (path or "").lstrip("/")
        base_path = urllib.parse.urlparse(self.base_url).path.rstrip("/")
        # Never duplicate a '/dav' segment already present in the base URL path.
        if base_path.endswith("/dav") and (norm == "/dav" or norm.startswith("/dav/")):
            norm = norm[4:] or "/"
        # Never duplicate a trailing root segment already included in base_url (e.g. /dav/115open).
        base_tail = base_path.rsplit("/", 1)[-1] if base_path else ""
        if base_tail and base_tail != "dav":
            if norm == "/" + base_tail or norm.startswith("/" + base_tail + "/"):
                norm = norm[len(base_tail) + 1:] or "/"
        return self.base_url + urllib.parse.quote(norm)

    def _dav_prefix_path(self) -> str:
        return urllib.parse.urlparse(self.base_url).path.rstrip("/")

    def request(
        self,
        method: str,
        path: str,
        data: Optional[bytes] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[int] = None,
    ) -> Tuple[int, bytes]:
        if not self.base_url:
            raise WebDAVError("WebDAV base_url is not configured")
        req = urllib.request.Request(self.build_url(path), data=data, method=method)
        if self._auth:
            req.add_header("Authorization", self._auth)
        for k, v in (headers or {}).items():
            req.add_header(k, v)
        last_exc: Optional[Exception] = None
        for attempt in range(1, self.retries + 1):
            try:
                with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                    return resp.status, resp.read()
            except urllib.error.HTTPError as exc:
                body = exc.read()
                if exc.code in (200, 201, 204, 207):
                    return exc.code, body
                if exc.code == 404:
                    return 404, body
                if exc.code in (405, 409) and method == "MKCOL":
                    return exc.code, body
                if exc.code in (429, 500, 502, 503, 504) and attempt < self.retries:
                    time.sleep(2 * attempt)
                    continue
                raise WebDAVError(f"HTTP {exc.code} {method} {path}: {body[:200]!r}") from exc
            except OSError as exc:
                last_exc = exc
                if attempt < self.retries:
                    time.sleep(2 * attempt)
                    continue
                raise WebDAVError(f"{method} {path}: {exc}") from last_exc
        raise WebDAVError(f"WebDAV failed {method} {path}")

    def propfind(self, path: str, depth: str = "1") -> List[dict]:
        body = (
            b'<?xml version="1.0" encoding="utf-8"?>'
            b'<d:propfind xmlns:d="DAV:">'
            b"<d:prop><d:resourcetype/><d:getcontentlength/>"
            b"<d:getlastmodified/><d:getetag/></d:prop>"
            b"</d:propfind>"
        )
        status, xml_bytes = self.request(
            "PROPFIND",
            path,
            data=body,
            headers={"Depth": depth, "Content-Type": "application/xml"},
        )
        if status == 404 or not xml_bytes:
            return []
        root = ET.fromstring(xml_bytes)
        dav_prefix = self._dav_prefix_path()
        rows: List[dict] = []
        for resp_el in root:
            if not resp_el.tag.endswith("response"):
                continue
            href = ""
            is_dir = False
            size = 0
            mtime = 0.0
            etag = ""
            for child in resp_el:
                tag = child.tag.split("}", 1)[-1]
                if tag == "href":
                    href = child.text or ""
                elif tag == "propstat":
                    for node in child.iter():
                        ntag = node.tag.split("}", 1)[-1]
                        if ntag == "collection":
                            is_dir = True
                        elif ntag == "getcontentlength" and node.text:
                            try:
                                size = int(node.text)
                            except ValueError:
                                size = 0
                        elif ntag == "getlastmodified" and node.text:
                            try:
                                mtime = parsedate_to_datetime(node.text).timestamp()
                            except (TypeError, ValueError, OverflowError):
                                mtime = 0.0
                        elif ntag == "getetag" and node.text:
                            etag = node.text.strip().strip('"')
            if href.startswith("http://") or href.startswith("https://"):
                href = urllib.parse.urlparse(href).path
            href = urllib.parse.unquote(href).rstrip("/")
            if dav_prefix and href.startswith(dav_prefix + "/"):
                href = href[len(dav_prefix):]
            elif dav_prefix and href == dav_prefix:
                href = "/"
            if not href:
                continue
            name = href.rsplit("/", 1)[-1]
            rows.append(
                {
                    "path": href,
                    "name": name,
                    "is_dir": is_dir,
                    "size": size,
                    "mtime": mtime,
                    "etag": etag,
                }
            )
        return rows

    def stat(self, path: str) -> Optional[dict]:
        norm = path.rstrip("/")
        for row in self.propfind(norm, depth="0"):
            if row["path"].rstrip("/") == norm:
                return row
        return None

    def exists(self, path: str) -> bool:
        return self.stat(path) is not None

    def mkcol(self, path: str, stop_roots: Optional[set] = None) -> None:
        norm = path.rstrip("/")
        if not norm or norm == "/" or self.exists(norm):
            return
        parent = str(PurePosixPath(norm).parent)
        stops = stop_roots or {"/", ""}
        if parent not in stops and parent != norm:
            self.mkcol(parent, stop_roots=stops)
        status, _ = self.request("MKCOL", norm)
        if status not in (201, 405, 409):
            raise WebDAVError(f"MKCOL {norm} returned HTTP {status}")
        if self.sleep_sec:
            time.sleep(self.sleep_sec)

    def move_file(self, src: str, dest: str, dry_run: bool = False) -> bool:
        if dry_run:
            return True
        parent = str(PurePosixPath(dest).parent)
        self.mkcol(parent)
        status, _ = self.request(
            "MOVE",
            src,
            headers={"Destination": self.build_url(dest), "Overwrite": "F"},
        )
        if status not in (201, 204):
            raise WebDAVError(f"MOVE failed HTTP {status}: {src} -> {dest}")
        if self.sleep_sec:
            time.sleep(self.sleep_sec)
        if not self.exists(dest):
            raise WebDAVError(f"MOVE destination unreadable: {src} -> {dest}")
        return True

    def delete_file_with_size(self, path: str, dry_run: bool = False) -> Tuple[bool, int]:
        """Delete a single non-directory file and return (deleted, file_size_bytes)."""
        info = self.stat(path)
        if info is None:
            return False, 0
        if info.get("is_dir"):
            raise WebDAVError(f"SAFETY REFUSAL: attempted directory DELETE on {path}")
        size = int(info.get("size") or 0)
        if dry_run:
            return True, size
        status, _ = self.request("DELETE", path)
        if status not in (200, 202, 204):
            raise WebDAVError(f"DELETE failed HTTP {status}: {path}")
        if self.sleep_sec:
            time.sleep(self.sleep_sec)
        return True, size

    def delete_file(self, path: str, dry_run: bool = False) -> bool:
        """Delete a single non-directory file. Hard-refuses if target is a directory."""
        deleted, _ = self.delete_file_with_size(path, dry_run=dry_run)
        return deleted

    def delete_empty_dir(self, path: str, allowed_root: str, dry_run: bool = False) -> bool:
        """Delete a verified-empty subdirectory strictly inside allowed_root.

        Safety locks:
        1. Must be a strict descendant of allowed_root (never deletes allowed_root itself or '/')
        2. Live PROPFIND depth=1 must confirm it is a directory with 0 remaining children
        """
        norm_path = (path or "").rstrip("/")
        norm_root = (allowed_root or "").rstrip("/")
        if (
            not norm_root
            or norm_root == "/"
            or not norm_path
            or norm_path == norm_root
            or not norm_path.startswith(norm_root + "/")
            or ".." in PurePosixPath(norm_path).parts
        ):
            raise WebDAVError(
                f"SAFETY REFUSAL: empty-dir DELETE outside allowed root: {path} (root={allowed_root})"
            )

        rows = self.propfind(norm_path, depth="1")
        if not rows:
            return False

        self_row = None
        children = []
        for row in rows:
            if row["path"].rstrip("/") == norm_path:
                self_row = row
            else:
                children.append(row)

        if self_row is None or not self_row.get("is_dir"):
            raise WebDAVError(f"SAFETY REFUSAL: target is not a directory: {path}")
        if children:
            return False
        if dry_run:
            return True

        status, _ = self.request("DELETE", norm_path)
        if status not in (200, 202, 204):
            raise WebDAVError(f"DELETE empty dir failed HTTP {status}: {norm_path}")
        if self.sleep_sec:
            time.sleep(self.sleep_sec)
        return True
