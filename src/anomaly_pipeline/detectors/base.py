"""Detector interface."""

from __future__ import annotations

from abc import ABC, abstractmethod

from anomaly_pipeline.core.models import Detection, FeatureVector, StreamEvent


class BaseDetector(ABC):
    name: str

    @abstractmethod
    def detect(self, event: StreamEvent, features: FeatureVector) -> Detection:
        raise NotImplementedError
