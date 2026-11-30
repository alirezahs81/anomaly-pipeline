"""Orchestrates ingest → features → detectors → alerts."""

from __future__ import annotations

from anomaly_pipeline.core.models import Alert, Detection, PipelineStats, Severity, StreamEvent
from anomaly_pipeline.detectors.base import BaseDetector
from anomaly_pipeline.detectors.rules import (
    RateBurstDetector,
    SpikeDetector,
    ThresholdDetector,
    ZScoreDetector,
)
from anomaly_pipeline.features.window import compute_features
from anomaly_pipeline.stream.memory_bus import MemoryEventBus


_SEVERITY_RANK = {
    Severity.INFO: 0,
    Severity.LOW: 1,
    Severity.MEDIUM: 2,
    Severity.HIGH: 3,
    Severity.CRITICAL: 4,
}


def _max_severity(detections: list[Detection]) -> Severity:
    best = Severity.INFO
    for d in detections:
        if _SEVERITY_RANK[d.severity] > _SEVERITY_RANK[best]:
            best = d.severity
    return best


class AnomalyPipeline:
    def __init__(
        self,
        bus: MemoryEventBus | None = None,
        detectors: list[BaseDetector] | None = None,
        history_window: int = 50,
    ) -> None:
        self.bus = bus or MemoryEventBus()
        self.detectors = detectors or [
            ZScoreDetector(threshold=3.0),
            SpikeDetector(ratio_threshold=2.5),
            ThresholdDetector(max_value=100.0),
            RateBurstDetector(min_count=25),
        ]
        self.history_window = history_window
        self.stats = PipelineStats()

    def process(self, event: StreamEvent) -> Alert | None:
        self.bus.publish_event(event)
        history = self.bus.entity_history(event.entity_id)[-self.history_window :]
        features = compute_features(history, event.entity_id)
        detections = [d.detect(event, features) for d in self.detectors]
        anomalies = [d for d in detections if d.is_anomaly]

        self.stats.events_processed += 1
        self.stats.last_event_at = event.timestamp

        if not anomalies:
            return None

        self.stats.anomalies_detected += 1
        severity = _max_severity(anomalies)
        message = f"Anomaly on {event.entity_id}: " + "; ".join(
            f"{d.detector}({d.reason})" for d in anomalies
        )
        alert = Alert(
            entity_id=event.entity_id,
            event_id=event.event_id,
            detections=anomalies,
            severity=severity,
            message=message,
            features=features.features,
        )
        self.bus.publish_alert(alert)
        self.stats.alerts_emitted += 1
        return alert

    def process_many(self, events: list[StreamEvent]) -> list[Alert]:
        alerts: list[Alert] = []
        for event in events:
            alert = self.process(event)
            if alert:
                alerts.append(alert)
        return alerts
