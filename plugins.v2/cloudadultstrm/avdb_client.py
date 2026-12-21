"""HTTP clients for AVdb (LTX source lookup, download history, manual download) and optional Emby DateCreated."""
from __future__ import annotations

import json
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from typing import Dict, List, Optional, Set, Tuple


class AVdbError(RuntimeError):
    """Raised when an AVdb API call fails."""


DEFAULT_LTX_WEBSITES: Tuple[str, ...] = ("ltx", "ltxjav")
ED2K_SIZE_RE = re.compile(r"^ed2k://\|file\|[^|]*\|(\d+)\|", re.I)


def parse_ed2k_size(magnet: str) -> Optional[int]:
    """Extract byte size from an ed2k link's 4th pipe segment if present."""
    if not magnet:
        return None
    m = ED2K_SIZE_RE.match(magnet.strip())
    if not m:
        return None
    try:
        return int(m.group(1))
    except ValueError:
        return None


class AVdbClient:
    """Pure-stdlib HTTP client for AVdb REST API (li-peifeng/AVdb-Only)."""

    def __init__(
        self,
        base_url: str,
        username: str = "",
        password: str = "",
        token: str = "",
        timeout: int = 30,
    ) -> None:
        self.base_url = (base_url or "").rstrip("/")
        self.username = (username or "").strip()
        self.password = password or ""
        self._token = (token or "").strip()
        self.timeout = timeout

    def _ensure_token(self, force_refresh: bool = False) -> str:
        if self._token and not force_refresh:
            return self._token
        if not self.password:
            return self._token
        url = f"{self.base_url}/api/v1/users/login"
        form = urllib.parse.urlencode(
            {"username": self.username, "password": self.password}
        ).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=form,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")[:300]
            raise AVdbError(f"AVdb 登录失败 (HTTP {exc.code}): {body}") from exc
        except Exception as exc:
            raise AVdbError(f"AVdb 登录异常: {exc}") from exc

        token = (
            data.get("access_token")
            or (data.get("data") or {}).get("access_token")
            or data.get("token")
            or ""
        )
        if not token:
            raise AVdbError("AVdb 登录响应未返回 access_token")
        self._token = str(token).strip()
        return self._token

    def _request_json(
        self,
        method: str,
        path: str,
        body: Optional[dict] = None,
        params: Optional[dict] = None,
        retry_auth: bool = True,
    ) -> dict:
        token = self._ensure_token()
        url = f"{self.base_url}{path}"
        if params:
            url = f"{url}?{urllib.parse.urlencode(params)}"
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers: Dict[str, str] = {}
        if data is not None:
            headers["Content-Type"] = "application/json"
        if token:
            headers["Authorization"] = f"Bearer {token}"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            if exc.code == 401 and retry_auth and self.password:
                self._ensure_token(force_refresh=True)
                return self._request_json(method, path, body=body, params=params, retry_auth=False)
            raw = exc.read().decode("utf-8", errors="replace")[:300]
            raise AVdbError(f"AVdb {method} {path} 失败 (HTTP {exc.code}): {raw}") from exc
        except Exception as exc:
            raise AVdbError(f"AVdb {method} {path} 请求异常: {exc}") from exc

    @staticmethod
    def _extract_page(resp: dict) -> Tuple[List[dict], int, Optional[bool]]:
        """Extract list, total count, and optional hasMore flag across AVdb Python/Go response envelopes."""
        if not isinstance(resp, dict):
            return [], 0, False
        payload = resp.get("data") if isinstance(resp.get("data"), dict) else resp
        has_more_raw = payload.get("hasMore") if "hasMore" in payload else payload.get("has_more")
        has_more = has_more_raw if isinstance(has_more_raw, bool) else None
        for key in ("items", "list", "records", "rows", "articles"):
            if isinstance(payload.get(key), list):
                total = int(payload.get("total") or payload.get("count") or len(payload[key]))
                return payload[key], total, has_more
        if isinstance(resp.get("data"), list):
            return resp["data"], len(resp["data"]), has_more
        return [], 0, False

    @classmethod
    def _extract_items(cls, resp: dict) -> Tuple[List[dict], int]:
        """Extract list & total count across common AVdb response envelopes."""
        items, total, _ = cls._extract_page(resp)
        return items, total

    @staticmethod
    def _normalize_keywords(ltx_keywords: Optional[List[str]] = None) -> List[str]:
        return [k.strip() for k in (ltx_keywords or ["LTX"]) if k and k.strip()] or ["LTX"]

    @staticmethod
    def _extract_tags(item: dict) -> List[str]:
        """Normalize AVdb tags / resource_tags fields into a flat string list."""
        out: List[str] = []
        for field in ("tags", "resource_tags"):
            val = item.get(field)
            if isinstance(val, str) and val.strip():
                try:
                    parsed = json.loads(val)
                    if isinstance(parsed, list):
                        out.extend(str(x) for x in parsed if x is not None)
                    elif parsed:
                        out.append(str(parsed))
                except ValueError:
                    out.append(val)
            elif isinstance(val, list):
                out.extend(str(x) for x in val if x is not None)
        return out

    @staticmethod
    def _is_ltx_item(
        website: str,
        section: str,
        text: str,
        tags: List[str],
        kw_upper: List[str],
        dedicated_websites: Set[str],
        dedicated_sections: Set[Tuple[str, str]],
    ) -> bool:
        """True if an item belongs to any dedicated LTX site/section or matches LTX keywords."""
        w_low = (website or "").strip().lower()
        s_low = (section or "").strip().lower()
        if w_low and w_low in dedicated_websites:
            return True
        if (w_low, s_low) in dedicated_sections:
            return True
        hay = " ".join([website or "", section or "", text or "", *tags]).upper()
        return any(k in hay for k in kw_upper)

    def discover_ltx_sources(
        self,
        ltx_keywords: Optional[List[str]] = None,
    ) -> Tuple[List[str], List[Tuple[str, str]]]:
        """Dynamically discover dedicated LTX websites and cross-site LTX sections from AVdb categories."""
        keywords = self._normalize_keywords(ltx_keywords)
        kw_upper = [k.upper() for k in keywords]
        try:
            resp = self._request_json("GET", "/api/v1/articles/categories")
        except Exception:
            return list(DEFAULT_LTX_WEBSITES), []

        data = resp.get("data") if isinstance(resp, dict) else None
        if not isinstance(data, list):
            return list(DEFAULT_LTX_WEBSITES), []

        websites: List[str] = []
        seen_w: Set[str] = set()
        sections: List[Tuple[str, str]] = []
        seen_s: Set[Tuple[str, str]] = set()
        for entry in data:
            if not isinstance(entry, dict):
                continue
            website = str(entry.get("website") or "").strip()
            section = str(entry.get("name") or entry.get("section") or "").strip()
            if not website:
                continue
            w_low = website.lower()
            s_low = section.lower()
            if any(k in w_low.upper() for k in kw_upper):
                if w_low not in seen_w:
                    seen_w.add(w_low)
                    websites.append(website)
            elif section and any(k in section.upper() for k in kw_upper):
                pair_key = (w_low, s_low)
                if pair_key not in seen_s:
                    seen_s.add(pair_key)
                    sections.append((website, section))
        return websites, sections

    @staticmethod
    def _split_numbers(raw_number: str) -> List[str]:
        """Split comma/whitespace separated numbers like 'HUNTC-701,HUNTC-00701'."""
        codes: List[str] = []
        for part in re.split(r"[,，;/\s]+", str(raw_number or "")):
            c = part.strip().upper()
            if c and c not in codes:
                codes.append(c)
        return codes

    @staticmethod
    def _article_priority(item: dict, ltx_keywords: Optional[List[str]] = None) -> Tuple[int, str, int]:
        """Higher priority = preferred LTX source.

        Tier 3: CN-sub LTX
        Tier 2: Any dedicated LTX site (ltx, ltxjav, future ltx*) or dedicated LTX section (x1080x/LTX, etc.) — equal priority
        Tier 1: Keyword-matched LTX in regular sections (e.g. sehuatang/亚洲无码)
        Tie-breaker: newer publish_date, then higher tid.
        """
        kw_upper = [k.strip().upper() for k in (ltx_keywords or ["LTX"]) if k and k.strip()] or ["LTX"]
        website = str(item.get("website") or "").strip().upper()
        section = str(item.get("section") or "").strip().upper()
        title = str(item.get("title") or "")
        has_sub = ("字幕" in section) or ("中字" in title) or ("字幕" in title) or ("-C" in title.upper())
        is_dedicated = any(k in website for k in kw_upper) or any(k in section for k in kw_upper)
        if has_sub:
            rank = 3
        elif is_dedicated:
            rank = 2
        else:
            rank = 1
        return (rank, str(item.get("publish_date") or ""), int(item.get("tid") or 0))

    def _collect_articles(
        self,
        query: dict,
        by_code: Dict[str, List[dict]],
        seen_tids: Set[Tuple[str, int]],
        ltx_keywords: Optional[List[str]] = None,
        dedicated_websites: Optional[Set[str]] = None,
        dedicated_sections: Optional[Set[Tuple[str, str]]] = None,
        max_pages: int = 500,
        page_size: int = 100,
    ) -> None:
        kw_upper = [k.strip().upper() for k in (ltx_keywords or []) if k and k.strip()]
        ded_w = dedicated_websites if dedicated_websites is not None else set(DEFAULT_LTX_WEBSITES)
        ded_s = dedicated_sections or set()
        for page in range(1, max_pages + 1):
            body = {"page": page, "page_size": page_size, **query}
            resp = self._request_json("POST", "/api/v1/articles/search", body=body)
            items, total, has_more = self._extract_page(resp)
            if not items:
                break
            for item in items:
                if item.get("rejected"):
                    continue
                tid = item.get("tid") or item.get("id")
                if tid is None:
                    continue
                tid_int = int(tid)
                website = str(item.get("website") or "")
                section = str(item.get("section") or "")
                title = str(item.get("title") or "")
                tags = self._extract_tags(item)
                if kw_upper and not self._is_ltx_item(website, section, title, tags, kw_upper, ded_w, ded_s):
                    continue
                magnet = str(item.get("magnet") or "")
                entry = {
                    "tid": tid_int,
                    "website": website,
                    "section": section,
                    "title": title,
                    "magnet": magnet,
                    "size_bytes": parse_ed2k_size(magnet),
                    "publish_date": str(item.get("publish_date") or item.get("created_at") or ""),
                }
                for code in self._split_numbers(item.get("number") or ""):
                    if (code, tid_int) in seen_tids:
                        continue
                    seen_tids.add((code, tid_int))
                    by_code.setdefault(code, []).append({"number": code, **entry})
            if has_more is False:
                break
            if has_more is None and (page * page_size >= total or len(items) < page_size):
                break

    def list_ltx_articles(
        self,
        ltx_keywords: Optional[List[str]] = None,
        max_pages: int = 500,
        page_size: int = 100,
    ) -> Dict[str, List[dict]]:
        """Fetch active LTX articles across ALL AVdb sites/sections via dynamic category discovery + keyword fallback."""
        keywords = self._normalize_keywords(ltx_keywords)
        dedicated_websites, dedicated_sections = self.discover_ltx_sources(keywords)
        ded_w_set = {w.lower() for w in dedicated_websites}
        ded_s_set = {(w.lower(), s.lower()) for w, s in dedicated_sections}

        queries: List[Tuple[dict, bool]] = []
        seen_q: Set[str] = set()
        for w in dedicated_websites:
            q = {"website": w}
            qk = json.dumps(q, sort_keys=True, ensure_ascii=False)
            if qk not in seen_q:
                seen_q.add(qk)
                queries.append((q, False))
        for w, s in dedicated_sections:
            q = {"website": w, "section": s}
            qk = json.dumps(q, sort_keys=True, ensure_ascii=False)
            if qk not in seen_q:
                seen_q.add(qk)
                queries.append((q, False))
        for kw in keywords:
            q = {"keyword": kw}
            qk = json.dumps(q, sort_keys=True, ensure_ascii=False)
            if qk not in seen_q:
                seen_q.add(qk)
                queries.append((q, True))

        by_code: Dict[str, List[dict]] = {}
        seen_tids: Set[Tuple[str, int]] = set()
        first_err: Optional[Exception] = None
        succeeded = 0
        for q, filter_kw in queries:
            try:
                self._collect_articles(
                    q,
                    by_code,
                    seen_tids,
                    ltx_keywords=keywords if filter_kw else None,
                    dedicated_websites=ded_w_set,
                    dedicated_sections=ded_s_set,
                    max_pages=max_pages,
                    page_size=page_size,
                )
                succeeded += 1
            except Exception as exc:
                if first_err is None:
                    first_err = exc
        if succeeded == 0 and first_err is not None:
            raise first_err
        for arts in by_code.values():
            arts.sort(key=lambda a: self._article_priority(a, keywords), reverse=True)
        return by_code

    def search_ltx_by_number(
        self,
        number: str,
        ltx_keywords: Optional[List[str]] = None,
    ) -> List[dict]:
        """Targeted lookup for a single code across ALL LTX sites/sections in AVdb."""
        code = (number or "").strip().upper()
        if not code:
            return []
        keywords = self._normalize_keywords(ltx_keywords)
        kw_upper = [k.upper() for k in keywords]
        dedicated_websites, dedicated_sections = self.discover_ltx_sources(keywords)
        ded_w_set = {w.lower() for w in dedicated_websites}
        ded_s_set = {(w.lower(), s.lower()) for w, s in dedicated_sections}

        resp = self._request_json(
            "POST",
            "/api/v1/articles/search",
            body={
                "page": 1,
                "page_size": 50,
                "number": code,
            },
        )
        items, _, _ = self._extract_page(resp)
        results: List[dict] = []
        seen_tids: Set[int] = set()
        for item in items:
            if item.get("rejected"):
                continue
            item_codes = self._split_numbers(item.get("number") or "")
            tid = item.get("tid") or item.get("id")
            if code not in item_codes or tid is None:
                continue
            tid_int = int(tid)
            if tid_int in seen_tids:
                continue
            website = str(item.get("website") or "")
            section = str(item.get("section") or "")
            title = str(item.get("title") or "")
            tags = self._extract_tags(item)
            if not self._is_ltx_item(website, section, title, tags, kw_upper, ded_w_set, ded_s_set):
                continue
            seen_tids.add(tid_int)
            magnet = str(item.get("magnet") or "")
            results.append(
                {
                    "tid": tid_int,
                    "number": code,
                    "website": website,
                    "section": section,
                    "title": title,
                    "magnet": magnet,
                    "size_bytes": parse_ed2k_size(magnet),
                    "publish_date": str(item.get("publish_date") or item.get("created_at") or ""),
                }
            )
        results.sort(key=lambda a: self._article_priority(a, keywords), reverse=True)
        return results

    def list_ltx_downloaded_numbers(
        self,
        ltx_keywords: Optional[List[str]] = None,
        max_pages: int = 200,
        page_size: int = 100,
    ) -> Set[str]:
        """Fetch uppercase codes already downloaded as LTX across ALL dynamically discovered sites/sections."""
        keywords = self._normalize_keywords(ltx_keywords)
        kw_upper = [k.upper() for k in keywords]
        dedicated_websites, dedicated_sections = self.discover_ltx_sources(keywords)
        ded_w_set = {w.lower() for w in dedicated_websites}
        ded_s_set = {(w.lower(), s.lower()) for w, s in dedicated_sections}

        done: Set[str] = set()
        accepted_statuses = {"submitted", "accepted", "success", "completed", "done"}

        queries: List[dict] = []
        seen_q: Set[str] = set()
        for q in (
            [{"website": w} for w in dedicated_websites]
            + [{"website": w, "section": s} for w, s in dedicated_sections]
            + [{"keyword": kw} for kw in keywords]
        ):
            qk = json.dumps(q, sort_keys=True, ensure_ascii=False)
            if qk not in seen_q:
                seen_q.add(qk)
                queries.append(q)

        first_err: Optional[Exception] = None
        succeeded = 0
        for q in queries:
            try:
                for page in range(1, max_pages + 1):
                    resp = self._request_json(
                        "POST",
                        "/api/v1/download-log/search",
                        body={"page": page, "page_size": page_size, **q},
                    )
                    items, total, has_more = self._extract_page(resp)
                    if not items:
                        break
                    for item in items:
                        status = str(item.get("status") or "").strip().lower()
                        if status and status not in accepted_statuses:
                            continue
                        website = str(item.get("website") or "")
                        title = str(item.get("title") or "")
                        resource_name = str(item.get("resource_name") or "")
                        source_name = str(item.get("source_name") or "")
                        section = str(item.get("section") or "")
                        tags = self._extract_tags(item)
                        if not self._is_ltx_item(
                            website,
                            section,
                            f"{title} {resource_name} {source_name}",
                            tags,
                            kw_upper,
                            ded_w_set,
                            ded_s_set,
                        ):
                            continue
                        for code in self._split_numbers(item.get("number") or ""):
                            done.add(code)
                    if has_more is False:
                        break
                    if has_more is None and (page * page_size >= total or len(items) < page_size):
                        break
                succeeded += 1
            except Exception as exc:
                if first_err is None:
                    first_err = exc
        if succeeded == 0 and first_err is not None:
            raise first_err
        return done

    def submit_download(self, tid: int, downloader: str, save_path: str) -> dict:
        """Submit an AVdb article download to the specified downloader & cloud staging path."""
        return self._request_json(
            "GET",
            "/api/v1/articles/download/manul",
            params={
                "tid": int(tid),
                "downloader": downloader,
                "save_path": save_path,
            },
        )


def fetch_emby_dates_by_path(
    emby_url: str,
    emby_api_key: str,
    timeout: int = 30,
) -> Dict[str, int]:
    """Optionally fetch authoritative Emby/Jellyfin DateCreated epochs keyed by normalized Path."""
    base = (emby_url or "").rstrip("/")
    key = (emby_api_key or "").strip()
    if not base or not key:
        return {}
    dates: Dict[str, int] = {}
    start = 0
    total: Optional[int] = None
    while total is None or start < total:
        params = urllib.parse.urlencode(
            {
                "Recursive": "true",
                "IncludeItemTypes": "Movie",
                "Fields": "DateCreated,Path",
                "StartIndex": start,
                "Limit": 500,
                "api_key": key,
            }
        )
        url = f"{base}/emby/Items?{params}"
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        total = int(data.get("TotalRecordCount") or 0)
        batch = data.get("Items") or []
        for item in batch:
            p = (item.get("Path") or "").replace("\\", "/")
            dc = item.get("DateCreated") or ""
            if not p or not dc:
                continue
            try:
                norm_dc = re.sub(r"\.(\d{6})\d+", r".\1", dc.replace("Z", "+00:00"))
                dates[p] = int(datetime.fromisoformat(norm_dc).timestamp())
            except ValueError:
                continue
        if not batch:
            break
        start += len(batch)
    return dates
