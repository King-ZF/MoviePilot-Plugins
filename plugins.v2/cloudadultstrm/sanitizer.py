"""Filename sanitization, code parsing, and junk detection for JP/EN/CN/GENERIC zones."""
from __future__ import annotations

import re
from pathlib import PurePosixPath
from typing import Iterable, Optional, Set, Tuple

VIDEO_EXT: Set[str] = {
    ".mp4", ".mkv", ".avi", ".wmv", ".mov", ".m4v", ".ts", ".m2ts",
    ".iso", ".vob", ".flv", ".webm", ".mpg", ".mpeg",
}

JUNK_EXT: Set[str] = {
    ".html", ".htm", ".h5", ".mht", ".chm", ".txt", ".url", ".lnk", ".pdf",
    ".torrent", ".nfo", ".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp",
    ".exe", ".apk", ".zip", ".rar", ".7z", ".iso.tmp",
}

SKIP_NAMES: Set[str] = {".keep", ".embyignore", "desktop.ini", ".DS_Store"}
SIDECAR_DIR_NAMES: Set[str] = {"extrafanart", ".actors", "extrafanarts"}

DEFAULT_KEEP_TOKENS: Set[str] = {
    "LTX", "U", "UC", "US", "URC", "UCR", "UNCENSORED", "UNCEN", "LEAK",
    "HACK", "CRACK", "DECRYPT", "破解", "无码破解",
    "C", "CH", "CHS", "CHT", "SUB", "中字", "字幕", "中文字幕",
    "4K", "8K",
}

PREFIX_RE = re.compile(r"^(?:https?://)?(?:www\d*\.)?[A-Za-z0-9.-]+@", re.I)
FC2_RE = re.compile(r"(FC2[-_]?PPV[-_]?\d{4,10})", re.I)
NUM_PREFIX_CODE_RE = re.compile(r"(?<![A-Z0-9])(\d{2,3}[A-Z]{2,10}[-_]\d{2,6})(?!\d)", re.I)
CODE_RE = re.compile(r"(?<![A-Z0-9])([A-Z]{2,15}[-_]\d{2,6})(?!\d)", re.I)
CN_COMPACT_RE = re.compile(
    r"(?<![A-Z0-9])(91[A-Z]{1,4}|MD[A-Z]{0,2}|MSD|MKY|TM[A-Z]?|XK[A-Z]{0,2}|XB|PMC|PMX|RAS|CUS|PH|QD|RS)[-_]?(\d{3,5})(?!\d)",
    re.I,
)
PART_RE = re.compile(r"(?:CD|PART)\d+", re.I)
ILLEGAL_CHARS_RE = re.compile(r'[*?"<>|\x00-\x1f]+')
CJK_RE = re.compile(r"[\u3000-\u303f\u4e00-\u9fff\uff00-\uffef]+")
EN_SUB_RE = re.compile(
    r"(?:中文字幕|中字|字幕|(?<![A-Za-z0-9])(?:CHS|CHT)(?![A-Za-z0-9])"
    r"|(?:[-_.\s\(\[【])(?:CH|SUB|C)(?:[\)\]】])?(?:[-_.\s]*(?:4K|8K|2160P|1080P))?$)",
    re.I,
)
EN_VALID_RE = re.compile(r"[A-Za-z]{2,}")
BRACKET_RE = re.compile(r"^[\(\[【].*?[\)\]】]")
TRAIL_BRACKET_RE = re.compile(r"[\(\[【][^()\[\]【】]*[\)\]】]$")
DEFAULT_JUNK_PATTERN = (
    r"直播|信誉|社.?[區区].?[最最]?新|情報|情报|广告|廣告|telegram|加微信|qq群"
    r"|游戏大全|18\+游戏|H版|成人游戏|成人手游|色情游戏|996gg"
)
DEFAULT_EXTRA_JUNK_KEYWORDS = (
    "裸聊,菠菜,博彩,棋牌,赌场,澳门,葡京,威尼斯人,太阳城,百家乐,体育投注,"
    "防失联,防走丢,不迷路,最新地址,最新位址,永久域名,回家地址,发布页,"
    "聚合全网,聚合全網,福利导航,免费看片,下载APP,同城约炮,宣传片,电报群,"
    "游戏大全,18+游戏,H版,成人游戏,成人手游,色情游戏,美女直播,996gg"
)
VIDEO_AD_MAX_BYTES = 200 * 1024 * 1024  # Videos >= 200MB are never auto-deleted by ad keywords


def strip_prefix(name: str) -> str:
    return PREFIX_RE.sub("", name)


def split_clean_stem_ext(filename: str) -> Tuple[str, str]:
    """Strip URL prefixes, illegal characters ('**'), and duplicate video extensions."""
    cleaned = ILLEGAL_CHARS_RE.sub("", strip_prefix(filename)).strip()
    path = PurePosixPath(cleaned)
    ext = path.suffix.lower()
    stem = path.stem if ext else cleaned
    while True:
        trimmed = stem.rstrip(" ._-")
        inner_ext = PurePosixPath(trimmed).suffix.lower()
        if inner_ext in VIDEO_EXT:
            stem = PurePosixPath(trimmed).stem
            if not ext:
                ext = inner_ext
            continue
        stem = trimmed
        break
    stem = re.sub(r"\.{2,}", ".", stem).strip(" .")
    return stem, (ext or ".mp4")


def normalize_code(raw: str) -> str:
    return raw.upper().replace("_", "-")


def parse_code(name: str, region: str = "GENERIC") -> Optional[str]:
    """Extract standardized code for JP/CN/GENERIC. Never runs JP regex on EN."""
    if region == "EN":
        return None
    stem, _ = split_clean_stem_ext(name)
    fc2 = FC2_RE.search(stem)
    if fc2:
        code = normalize_code(fc2.group(1))
        if "PPV" not in code:
            code = code.replace("FC2-", "FC2-PPV-")
        return code
    upper = stem.upper()
    compact = upper.replace(" ", "")
    for pat in (NUM_PREFIX_CODE_RE, CODE_RE):
        match = pat.search(upper) or pat.search(compact)
        if match:
            return normalize_code(match.group(1))
    if region == "CN":
        m_cn = CN_COMPACT_RE.search(upper) or CN_COMPACT_RE.search(compact)
        if m_cn:
            return f"{m_cn.group(1).upper()}-{m_cn.group(2)}"
    return None


def parent_is_code_folder(
    name: str,
    region: str = "GENERIC",
    keep_tokens: Optional[Iterable[str]] = None,
) -> Optional[str]:
    if region == "EN":
        return None
    tokens_set = set(DEFAULT_KEEP_TOKENS) | {t.upper() for t in (keep_tokens or [])}
    stem, _ = split_clean_stem_ext(name)
    code = parse_code(stem, region)
    if not code:
        return None
    if len(stem) <= len(code) + 24:
        code_pat = re.escape(code).replace(r"\-", r"[-_]?")
        rest = re.sub(code_pat, "", stem, count=1, flags=re.I)
        tokens = [p for p in re.split(r"[-_.\s]+", rest) if p]
        if all(p.upper() in tokens_set or p in tokens_set or bool(PART_RE.fullmatch(p)) for p in tokens):
            return code
    return None


def clean_code_filename(
    filename: str,
    code: str,
    keep_tokens: Optional[Iterable[str]] = None,
    force_ltx: bool = False,
) -> str:
    tokens_set = set(DEFAULT_KEEP_TOKENS) | {t.strip() for t in (keep_tokens or []) if t.strip()}
    tokens_upper = {t.upper() for t in tokens_set}
    stem, ext = split_clean_stem_ext(filename)
    code_pat = re.escape(code).replace(r"\-", r"[-_]?")
    rest = re.sub(code_pat, " ", stem, count=1, flags=re.I)
    rest = PREFIX_RE.sub("", rest)
    kept = []
    seen = set()
    for part in re.split(r"[-_.\s]+", rest):
        if not part:
            continue
        key = part.upper()
        token = None
        if part in tokens_set:
            token = part
        elif key in tokens_upper:
            token = "C" if key == "C" else key
        elif PART_RE.fullmatch(key):
            token = key.lower()
        if token and token not in seen:
            seen.add(token)
            kept.append(token)
    if force_ltx and not any("LTX" in t.upper() for t in kept):
        kept.insert(0, "LTX")
    return "-".join([code] + kept) + ext


def clean_en_filename(filename: str) -> Optional[str]:
    """Sanitize EN filename for ThePornDB: strip CJK/dirty chars, keep studio+date+title+-C."""
    stem, ext = split_clean_stem_ext(filename)
    has_sub = bool(EN_SUB_RE.search(stem))
    while True:
        stripped = BRACKET_RE.sub("", stem).strip(" _-.")
        stripped = TRAIL_BRACKET_RE.sub("", stripped).strip(" _-.")
        if stripped == stem:
            break
        stem = stripped
    stem = CJK_RE.sub(" ", stem)
    stem = re.sub(r"(?:[-_.\s]+(?:CHS|CHT|SUB|CH|C))+$", "", stem, flags=re.I)
    stem = re.sub(r"[\s_]+", ".", stem)
    stem = re.sub(r"\.{2,}", ".", stem)
    stem = re.sub(r"-\.", ".", stem)
    stem = re.sub(r"\.-", ".", stem).strip(" .-")
    ascii_letters = sum(len(m) for m in EN_VALID_RE.findall(stem))
    if ascii_letters < 6:
        return None
    if has_sub and not stem.upper().endswith("-C"):
        stem = stem + "-C"
    return stem + ext


def clean_free_cn_filename(filename: str) -> Optional[str]:
    """Sanitize non-code CN/GENERIC filename without dropping Chinese titles."""
    stem, ext = split_clean_stem_ext(filename)
    while True:
        stripped = BRACKET_RE.sub("", stem).strip(" _-.")
        if stripped == stem:
            break
        stem = stripped
    stem = re.sub(r"\s+", " ", stem).strip(" ._-")
    if len(stem) < 2:
        return None
    return stem + ext


def is_junk_file(
    name: str,
    ext: str,
    size: int,
    parsed_code: Optional[str],
    region: str = "GENERIC",
    small_ad_mb: int = 40,
    extra_junk_keywords: Optional[Iterable[str]] = None,
) -> bool:
    ext_l = ext.lower()
    if ext_l in JUNK_EXT:
        return True
    pattern = DEFAULT_JUNK_PATTERN
    extras = [re.escape(k.strip()) for k in (extra_junk_keywords or []) if k.strip()]
    if extras:
        pattern = pattern + "|" + "|".join(extras)
    junk_re = re.compile(pattern, re.I)
    compact = re.sub(r"\s+", "", name)
    small_bytes = max(0, int(small_ad_mb)) * 1024 * 1024
    if junk_re.search(name) or junk_re.search(compact):
        # Safety shield: full-length videos (>= 200MB) are NEVER deleted by ad keywords
        if ext_l in VIDEO_EXT and size >= max(small_bytes, VIDEO_AD_MAX_BYTES):
            return False
        return True
    if region not in ("EN", "CN") and ext_l in VIDEO_EXT and size < small_bytes and parsed_code is None:
        return True
    return False
