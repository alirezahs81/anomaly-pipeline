"""In-memory event bus for local/dev/tests (Redis Streams optional later)."""

from __future__ import annotations

from collections import defaultdict, deque
from threading import Lock
from typing import Deque

from anomaly_pipeline.core.models import Alert, StreamEvent


class MemoryEventBus:
    """Simple pub/sub + history buffer."""

    def __init__(self, max_history: int = 10_000) -> None:
        self._events: Deque[StreamEvent] = deque(maxlen=max_history)
        self._alerts: Deque[Alert] = deque(maxlen=max_history)
        self._by_entity: dict[str, Deque[StreamEvent]] = defaultdict(lambda: deque(maxlen=1_000))
        self._lock = Lock()

    def publish_event(self, event: StreamEvent) -> None:
        with self._lock:
            self._events.append(event)
            self._by_entity[event.entity_id].append(event)

    def publish_alert(self, alert: Alert) -> None:
        with self._lock:
            self._alerts.append(alert)

    def recent_events(self, limit: int = 100, entity_id: str | None = None) -> list[StreamEvent]:
        with self._lock:
            if entity_id:
                items = list(self._by_entity.get(entity_id, []))
            else:
                items = list(self._events)
        return items[-limit:]

    def recent_alerts(self, limit: int = 100) -> list[Alert]:
        with self._lock:
            return list(self._alerts)[-limit:]

    def entity_history(self, entity_id: str) -> list[StreamEvent]:
        with self._lock:
            return list(self._by_entity.get(entity_id, []))
