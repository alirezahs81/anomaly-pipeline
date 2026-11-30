"""Domain models for events, features, detections, and alerts."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, Field


class Severity(str, Enum):
    INFO = "info"
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class StreamEvent(BaseModel):
    """Raw event entering the pipeline."""

    event_id: str = Field(default_factory=lambda: f"evt_{uuid4().hex[:12]}")
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    entity_id: str
    event_type: str = "metric"
    value: float | None = None
    payload: dict[str, Any] = Field(default_factory=dict)


class FeatureVector(BaseModel):
    """Computed features for an entity at a point in time."""

    entity_id: str
    timestamp: datetime
    features: dict[str, float]
    window_size: int = 0


class Detection(BaseModel):
    detector: str
    score: float
    threshold: float
    is_anomaly: bool
    severity: Severity = Severity.LOW
    reason: str = ""
    details: dict[str, Any] = Field(default_factory=dict)


class Alert(BaseModel):
    alert_id: str = Field(default_factory=lambda: f"alert_{uuid4().hex[:10]}")
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    entity_id: str
    event_id: str | None = None
    detections: list[Detection]
    severity: Severity
    message: str
    features: dict[str, float] = Field(default_factory=dict)


class PipelineStats(BaseModel):
    events_processed: int = 0
    anomalies_detected: int = 0
    alerts_emitted: int = 0
    last_event_at: datetime | None = None
