"""Path filtering and smart denoising engine for CloudDrive2 file events."""
from __future__ import annotations

import fnmatch
import posixpath
import re
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from app.sdk.logging import logger

from .models import NormalizedFileEvent, normalize_posix_path

DEFAULT_NOISE_PATTERNS: Tuple[str, ...] = (
    "*.clfstmp",
    "*.clfstmp.progress",
    ".keep",
    ".DS_Store",
    "Thumbs.db",
    "desktop.ini",
    "*.part",
    "*.tmp",
)

# Matches "foo(1).mp4" or "foo (2)" or "folder(1)"
_DUP_SUFFIX_RE = re.compile(r"^(.*?)(?:\s*\((\d+)\))(\.[^./]+)?$")


@dataclass
class FilterConfig:
    notify_create: bool = True
    notify_modify: bool = True
    notify_delete: bool = True
    notify_move: bool = True
    notify_rename: bool = True
    notify_other: bool = True
    include_patterns: List[str] = field(default_factory=list)
    exclude_patterns: List[str] = field(default_factory=list)
    ignore_default_noise: bool = True
    suppress_duplicate_rename: bool = True
    cancel_transient_create_delete: bool = True


@dataclass
class DenoiseStats:
    suppressed_noise: int = 0
    suppressed_duplicate_rename: int = 0
    suppressed_transient: int = 0
    deduplicated: int = 0
    filtered_action: int = 0

    @property
    def total_suppressed(self) -> int:
        return (
            self.suppressed_noise
            + self.suppressed_duplicate_rename
            + self.suppressed_transient
        )


def parse_pattern_lines(raw: str | List[str] | None) -> List[str]:
    """Parse newline-separated pattern text (ignoring blanks and # comments)."""
    if raw is None:
        return []
    if isinstance(raw, list):
        items = [str(x).strip() for x in raw]
    else:
        items = [line.strip() for line in str(raw).splitlines()]
    return [line for line in items if line and not line.startswith("#")]


def match_pattern(path: str, pattern: str) -> bool:
    """Match a virtual path against prefix, glob, or `re:` regex pattern."""
    norm_path = normalize_posix_path(path)
    pat = str(pattern or "").strip()
    if not norm_path or not pat:
        return False

    if pat.startswith("re:"):
        expr = pat[3:].strip()
        if not expr:
            return False
        try:
            return re.search(expr, norm_path) is not None
        except re.error as exc:
            logger.warning(f"[CloudDrive2Notify] 忽略无效正则规则 '{pat}': {exc}")
            return False

    base_name = posixpath.basename(norm_path)
    if any(ch in pat for ch in ("*", "?", "[")):
        norm_pat = pat.replace("\\", "/")
        return fnmatch.fnmatch(norm_path, norm_pat) or fnmatch.fnmatch(base_name, norm_pat)

    # Plain directory/path prefix match with boundary protection
    norm_prefix = normalize_posix_path(pat)
    if not norm_prefix:
        return False
    if norm_prefix == "/":
        return norm_path.startswith("/")
    if not norm_prefix.startswith("/") and norm_path.startswith("/"):
        # Relative plain name matches basename or path segment
        return base_name == norm_prefix or f"/{norm_prefix}/" in f"{norm_path}/"
    return norm_path == norm_prefix or norm_path.startswith(norm_prefix + "/")


def is_default_noise_path(path: str) -> bool:
    """Return True if path basename matches known transient/placeholder noise."""
    norm = normalize_posix_path(path)
    if not norm:
        return False
    base = posixpath.basename(norm)
    low_base = base.lower()
    for pat in DEFAULT_NOISE_PATTERNS:
        if fnmatch.fnmatch(base, pat) or fnmatch.fnmatch(low_base, pat.lower()):
            return True
    return False


def _event_paths(ev: NormalizedFileEvent) -> List[str]:
    paths: List[str] = []
    if ev.source_path:
        paths.append(ev.source_path)
    if ev.dest_path and ev.dest_path != ev.source_path:
        paths.append(ev.dest_path)
    return paths


def should_pass_path_filters(ev: NormalizedFileEvent, cfg: FilterConfig) -> Tuple[bool, bool]:
    """Check default noise, exclude blacklist, and include whitelist.

    Returns (passed, is_noise_or_excluded).
    """
    paths = _event_paths(ev)
    if not paths:
        return (not cfg.include_patterns), False

    if cfg.ignore_default_noise and any(is_default_noise_path(p) for p in paths):
        return False, True

    # Blacklist: for dual-path events (move/rename), suppress only when ALL non-empty paths match
    if cfg.exclude_patterns:
        if all(any(match_pattern(p, pat) for pat in cfg.exclude_patterns) for p in paths):
            return False, True

    # Whitelist: pass when ANY non-empty path matches
    if cfg.include_patterns:
        if not any(any(match_pattern(p, pat) for pat in cfg.include_patterns) for p in paths):
            return False, True

    return True, False


def _is_action_enabled(action: str, cfg: FilterConfig) -> bool:
    if action == "create":
        return cfg.notify_create
    if action == "modify":
        return cfg.notify_modify
    if action == "delete":
        return cfg.notify_delete
    if action == "move":
        return cfg.notify_move
    if action == "rename":
        return cfg.notify_rename
    if action == "move_rename":
        return cfg.notify_move or cfg.notify_rename
    return cfg.notify_other


def _is_duplicate_copy_pair(path_a: str, path_b: str) -> bool:
    """Detect whether two paths in the same directory are `name.ext` and `name(N).ext`."""
    dir_a, name_a = posixpath.split(path_a)
    dir_b, name_b = posixpath.split(path_b)
    if dir_a != dir_b or name_a == name_b:
        return False

    def _strip_dup(name: str) -> Tuple[str, Optional[str]]:
        m = _DUP_SUFFIX_RE.match(name)
        if not m:
            return name, None
        stem, num, ext = m.group(1), m.group(2), m.group(3) or ""
        return f"{stem}{ext}", num

    base_a, num_a = _strip_dup(name_a)
    base_b, num_b = _strip_dup(name_b)
    if base_a != base_b:
        return False
    # At least one side carries a numeric duplicate suffix like "(1)"
    return (num_a is not None) or (num_b is not None)


def _canonical_dup_key(path_a: str, path_b: str) -> Tuple[str, str, str]:
    dir_a = posixpath.dirname(path_a)
    p1, p2 = sorted((path_a, path_b))
    return (dir_a, p1, p2)


def _suppress_duplicate_renames(events: List[NormalizedFileEvent]) -> Tuple[List[NormalizedFileEvent], int]:
    """Suppress paired reverse renames (A -> B and B -> A) and 115 duplicate-file rename flaps."""
    drop_indices = set()
    suppressed = 0

    # Pass 1: exact reverse rename pairs A -> B matched with B -> A
    forward_buckets: Dict[Tuple[str, str], List[int]] = defaultdict(list)
    for idx, ev in enumerate(events):
        if ev.action != "rename" or not ev.source_path or not ev.dest_path:
            continue
        reverse_key = (ev.dest_path, ev.source_path)
        if forward_buckets.get(reverse_key):
            partner_idx = forward_buckets[reverse_key].pop(0)
            drop_indices.add(partner_idx)
            drop_indices.add(idx)
            suppressed += 2
        else:
            forward_buckets[(ev.source_path, ev.dest_path)].append(idx)

    # Pass 2: if a remaining rename is part of an observed A <-> A(N) flap group in the same batch,
    # suppress the leftover odd flap event(s) as well.
    flap_groups = set()
    for idx in drop_indices:
        ev = events[idx]
        if ev.action == "rename" and _is_duplicate_copy_pair(ev.source_path, ev.dest_path):
            flap_groups.add(_canonical_dup_key(ev.source_path, ev.dest_path))

    if flap_groups:
        for idx, ev in enumerate(events):
            if idx in drop_indices or ev.action != "rename":
                continue
            if ev.source_path and ev.dest_path and _canonical_dup_key(ev.source_path, ev.dest_path) in flap_groups:
                drop_indices.add(idx)
                suppressed += 1

    # Also detect unpaired duplicate rename bursts (>= 2 renames involving the same base & "(N)" copy)
    pair_indices: Dict[Tuple[str, str, str], List[int]] = defaultdict(list)
    for idx, ev in enumerate(events):
        if idx in drop_indices or ev.action != "rename":
            continue
        if ev.source_path and ev.dest_path and _is_duplicate_copy_pair(ev.source_path, ev.dest_path):
            pair_indices[_canonical_dup_key(ev.source_path, ev.dest_path)].append(idx)

    for key, idxs in pair_indices.items():
        if len(idxs) >= 2:
            for idx in idxs:
                drop_indices.add(idx)
                suppressed += 1

    kept = [ev for idx, ev in enumerate(events) if idx not in drop_indices]
    return kept, suppressed


def _cancel_transient_create_delete(events: List[NormalizedFileEvent]) -> Tuple[List[NormalizedFileEvent], int]:
    """Cancel same-batch create followed by delete for the exact same path (unless moved away)."""
    drop_indices = set()
    created_map: Dict[str, List[int]] = defaultdict(list)
    suppressed = 0

    for idx, ev in enumerate(events):
        path = ev.primary_path
        if not path:
            continue
        if ev.action == "create":
            created_map[path].append(idx)
        elif ev.action in ("move", "rename", "move_rename"):
            # If a created path is moved/renamed before deletion, do not cancel it
            if ev.source_path in created_map:
                created_map[ev.source_path].clear()
        elif ev.action == "delete":
            if created_map.get(path):
                create_idx = created_map[path].pop(0)
                drop_indices.add(create_idx)
                drop_indices.add(idx)
                suppressed += 2

    kept = [ev for idx, ev in enumerate(events) if idx not in drop_indices]
    return kept, suppressed


def _deduplicate_exact(events: List[NormalizedFileEvent]) -> Tuple[List[NormalizedFileEvent], int]:
    seen = set()
    kept: List[NormalizedFileEvent] = []
    removed = 0
    for ev in events:
        sig = (ev.action, ev.is_dir, ev.source_path, ev.dest_path)
        if sig in seen:
            removed += 1
            continue
        seen.add(sig)
        kept.append(ev)
    return kept, removed


def filter_incoming_events(
    events: List[NormalizedFileEvent],
    cfg: FilterConfig,
) -> Tuple[List[NormalizedFileEvent], int]:
    """Filter raw incoming events by default noise and include/exclude path patterns.

    Returns (passed_events, suppressed_noise_count).
    Note: action filtering and cross-event denoising run later on the full aggregated batch
    so intermediate create/delete or reverse rename pairs remain visible for cancellation.
    """
    passed: List[NormalizedFileEvent] = []
    suppressed = 0
    for ev in events:
        ok, is_noise = should_pass_path_filters(ev, cfg)
        if ok:
            passed.append(ev)
        elif is_noise:
            suppressed += 1
    return passed, suppressed


def denoise_batch(
    events: List[NormalizedFileEvent],
    cfg: FilterConfig,
) -> Tuple[List[NormalizedFileEvent], DenoiseStats]:
    """Run batch-level denoising (duplicate rename suppression, transient cancel, dedup, action filter)."""
    stats = DenoiseStats()
    working = list(events)

    if cfg.suppress_duplicate_rename:
        working, dup_cnt = _suppress_duplicate_renames(working)
        stats.suppressed_duplicate_rename = dup_cnt

    if cfg.cancel_transient_create_delete:
        working, trans_cnt = _cancel_transient_create_delete(working)
        stats.suppressed_transient = trans_cnt

    working, dedup_cnt = _deduplicate_exact(working)
    stats.deduplicated = dedup_cnt

    kept: List[NormalizedFileEvent] = []
    for ev in working:
        if _is_action_enabled(ev.action, cfg):
            kept.append(ev)
        else:
            stats.filtered_action += 1

    return kept, stats
