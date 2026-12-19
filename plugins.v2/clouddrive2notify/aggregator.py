"""Thread-safe dual-threshold debounce aggregator for CloudDrive2 file events."""
from __future__ import annotations

import threading
import time
from typing import Callable, Dict, List, Optional

from .models import AggregatedFileBatch, NormalizedFileEvent, current_timestamp


class FileEventAggregator:
    """Buffers file events with both idle debounce (`wait_seconds`) and max-wait cap (`max_wait_seconds`).

    - New events reset the idle timer, bounded by `max_wait_seconds` from the first event in the batch.
    - Reaching `max_items` triggers an immediate flush.
    - `update_policy()` adjusts timers without dropping pending events.
    - `flush_now()` synchronously flushes remaining buffered events (used during plugin reload/stop).
    """

    def __init__(
        self,
        on_flush: Callable[[AggregatedFileBatch], None],
        wait_seconds: int = 20,
        max_wait_seconds: int = 120,
        max_items: int = 100,
    ) -> None:
        self._on_flush = on_flush
        self._wait_seconds = max(1, int(wait_seconds))
        self._max_wait_seconds = max(self._wait_seconds, int(max_wait_seconds))
        self._max_items = max(1, int(max_items))

        self._lock = threading.Lock()
        self._timer: Optional[threading.Timer] = None
        self._events: List[NormalizedFileEvent] = []
        self._meta: Dict[str, str] = {}
        self._first_monotonic: Optional[float] = None
        self._first_event_time: str = ""
        self._last_event_time: str = ""
        self._suppressed_noise: int = 0
        self._truncated: int = 0

    def _cancel_timer_locked(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def _schedule_locked(self) -> None:
        self._cancel_timer_locked()
        if not self._events:
            return
        now = time.monotonic()
        elapsed = max(0.0, now - (self._first_monotonic or now))
        remaining_max = max(0.05, self._max_wait_seconds - elapsed)
        delay = min(float(self._wait_seconds), remaining_max)
        timer = threading.Timer(delay, self._on_timer)
        timer.daemon = True
        self._timer = timer
        timer.start()

    def _pop_batch_locked(self) -> Optional[AggregatedFileBatch]:
        self._cancel_timer_locked()
        if not self._events and self._suppressed_noise == 0 and self._truncated == 0:
            return None
        batch = AggregatedFileBatch(
            events=list(self._events),
            device_name=self._meta.get("device_name", ""),
            user_name=self._meta.get("user_name", ""),
            version=self._meta.get("version", ""),
            first_event_time=self._first_event_time,
            last_event_time=self._last_event_time,
            suppressed_noise_count=self._suppressed_noise,
            truncated_count=self._truncated,
        )
        self._events.clear()
        self._meta.clear()
        self._first_monotonic = None
        self._first_event_time = ""
        self._last_event_time = ""
        self._suppressed_noise = 0
        self._truncated = 0
        return batch

    def _on_timer(self) -> None:
        with self._lock:
            self._timer = None
            batch = self._pop_batch_locked()
        if batch is not None and (batch.events or batch.suppressed_noise_count > 0 or batch.truncated_count > 0):
            self._on_flush(batch)

    def add(
        self,
        events: List[NormalizedFileEvent],
        meta: Optional[Dict[str, str]] = None,
        suppressed_noise: int = 0,
        truncated: int = 0,
    ) -> None:
        if not events and suppressed_noise <= 0 and truncated <= 0:
            return

        batch_to_flush: Optional[AggregatedFileBatch] = None
        with self._lock:
            if self._first_monotonic is None:
                self._first_monotonic = time.monotonic()
            ts = (meta or {}).get("event_time") or (events[0].event_time if events else "") or current_timestamp()
            if not self._first_event_time:
                self._first_event_time = ts
            self._last_event_time = (events[-1].event_time if events else ts) or ts
            if meta:
                for key in ("device_name", "user_name", "version"):
                    val = str(meta.get(key) or "").strip()
                    if val:
                        self._meta[key] = val
            self._events.extend(events)
            self._suppressed_noise += max(0, int(suppressed_noise))
            self._truncated += max(0, int(truncated))

            if len(self._events) >= self._max_items:
                batch_to_flush = self._pop_batch_locked()
            elif self._events:
                self._schedule_locked()
            else:
                # Only noise/truncated counters arrived: flush lazily after idle window
                self._schedule_locked()

        if batch_to_flush is not None:
            self._on_flush(batch_to_flush)

    def update_policy(self, wait_seconds: int, max_wait_seconds: int, max_items: int) -> None:
        """Update debounce thresholds without discarding buffered events."""
        batch_to_flush: Optional[AggregatedFileBatch] = None
        with self._lock:
            self._wait_seconds = max(1, int(wait_seconds))
            self._max_wait_seconds = max(self._wait_seconds, int(max_wait_seconds))
            self._max_items = max(1, int(max_items))
            if self._events and len(self._events) >= self._max_items:
                batch_to_flush = self._pop_batch_locked()
            elif self._events:
                self._schedule_locked()
        if batch_to_flush is not None:
            self._on_flush(batch_to_flush)

    def pending_count(self) -> int:
        with self._lock:
            return len(self._events)

    def flush_now(self) -> Optional[AggregatedFileBatch]:
        with self._lock:
            batch = self._pop_batch_locked()
        if batch is not None and batch.events:
            self._on_flush(batch)
        return batch
