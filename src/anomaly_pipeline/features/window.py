"""Sliding-window feature computation from entity event history."""

from __future__ import annotations

import math
from datetime import datetime, timezone

from anomaly_pipeline.core.models import FeatureVector, StreamEvent


def _values(events: list[StreamEvent]) -> list[float]:
    out: list[float] = []
    for e in events:
        if e.value is not None:
            out.append(float(e.value))
        elif "amount" in e.payload:
            out.append(float(e.payload["amount"]))
        elif "count" in e.payload:
            out.append(float(e.payload["count"]))
    return out


def compute_features(events: list[StreamEvent], entity_id: str) -> FeatureVector:
    """Compute simple but useful streaming features from recent events."""
    vals = _values(events)
    n = len(vals)
    now = events[-1].timestamp if events else datetime.now(timezone.utc)

    if n == 0:
        features = {
            "count": 0.0,
            "sum": 0.0,
            "mean": 0.0,
            "std": 0.0,
            "min": 0.0,
            "max": 0.0,
            "range": 0.0,
            "last": 0.0,
            "rate_per_event": 0.0,
        }
    else:
        mean = sum(vals) / n
        var = sum((v - mean) ** 2 for v in vals) / n
        std = math.sqrt(var)
        features = {
            "count": float(n),
            "sum": float(sum(vals)),
            "mean": float(mean),
            "std": float(std),
            "min": float(min(vals)),
            "max": float(max(vals)),
            "range": float(max(vals) - min(vals)),
            "last": float(vals[-1]),
            "rate_per_event": float(vals[-1] - mean),
        }
        if n >= 2:
            features["delta"] = float(vals[-1] - vals[-2])
        else:
            features["delta"] = 0.0

    return FeatureVector(entity_id=entity_id, timestamp=now, features=features, window_size=n)
