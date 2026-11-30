"""Rule-based and statistical detectors."""

from __future__ import annotations

from anomaly_pipeline.core.models import Detection, FeatureVector, Severity, StreamEvent
from anomaly_pipeline.detectors.base import BaseDetector


class ZScoreDetector(BaseDetector):
    """Flag when last value is far from rolling mean in std units."""

    name = "zscore"

    def __init__(self, threshold: float = 3.0) -> None:
        self.threshold = threshold

    def detect(self, event: StreamEvent, features: FeatureVector) -> Detection:
        std = features.features.get("std", 0.0)
        last = features.features.get("last", 0.0)
        mean = features.features.get("mean", 0.0)
        if std < 1e-9 or features.window_size < 5:
            return Detection(
                detector=self.name,
                score=0.0,
                threshold=self.threshold,
                is_anomaly=False,
                severity=Severity.INFO,
                reason="Insufficient history for z-score",
            )
        z = abs(last - mean) / std
        is_anom = z >= self.threshold
        severity = Severity.HIGH if z >= self.threshold * 1.5 else Severity.MEDIUM if is_anom else Severity.INFO
        return Detection(
            detector=self.name,
            score=round(min(z / max(self.threshold, 1e-9), 5.0) / 5.0, 4),
            threshold=self.threshold,
            is_anomaly=is_anom,
            severity=severity,
            reason=f"z={z:.2f} (threshold={self.threshold})",
            details={"z": z, "last": last, "mean": mean, "std": std},
        )


class SpikeDetector(BaseDetector):
    """Flag sudden jump vs previous value relative to mean magnitude."""

    name = "spike"

    def __init__(self, ratio_threshold: float = 2.5) -> None:
        self.ratio_threshold = ratio_threshold

    def detect(self, event: StreamEvent, features: FeatureVector) -> Detection:
        delta = abs(features.features.get("delta", 0.0))
        mean = abs(features.features.get("mean", 0.0)) or 1.0
        ratio = delta / mean
        is_anom = features.window_size >= 2 and ratio >= self.ratio_threshold
        return Detection(
            detector=self.name,
            score=round(min(ratio / max(self.ratio_threshold, 1e-9), 3.0) / 3.0, 4),
            threshold=self.ratio_threshold,
            is_anomaly=is_anom,
            severity=Severity.MEDIUM if is_anom else Severity.INFO,
            reason=f"delta/mean={ratio:.2f}",
            details={"delta": delta, "ratio": ratio},
        )


class ThresholdDetector(BaseDetector):
    """Hard absolute threshold on last value."""

    name = "threshold"

    def __init__(self, max_value: float = 100.0) -> None:
        self.max_value = max_value

    def detect(self, event: StreamEvent, features: FeatureVector) -> Detection:
        last = features.features.get("last", 0.0)
        is_anom = last > self.max_value
        return Detection(
            detector=self.name,
            score=1.0 if is_anom else 0.0,
            threshold=self.max_value,
            is_anomaly=is_anom,
            severity=Severity.HIGH if is_anom else Severity.INFO,
            reason=f"last={last:.2f} max={self.max_value}",
            details={"last": last},
        )


class RateBurstDetector(BaseDetector):
    """Flag unusually high event counts in the window."""

    name = "rate_burst"

    def __init__(self, min_count: int = 20) -> None:
        self.min_count = min_count

    def detect(self, event: StreamEvent, features: FeatureVector) -> Detection:
        count = int(features.features.get("count", 0))
        is_anom = count >= self.min_count
        return Detection(
            detector=self.name,
            score=1.0 if is_anom else round(count / max(self.min_count, 1), 4),
            threshold=float(self.min_count),
            is_anomaly=is_anom,
            severity=Severity.MEDIUM if is_anom else Severity.INFO,
            reason=f"window_count={count}",
            details={"count": count},
        )
