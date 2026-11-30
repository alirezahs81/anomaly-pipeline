from anomaly_pipeline.core.models import StreamEvent
from anomaly_pipeline.core.pipeline import AnomalyPipeline
from anomaly_pipeline.detectors.rules import SpikeDetector, ThresholdDetector, ZScoreDetector
from anomaly_pipeline.features.window import compute_features
from anomaly_pipeline.stream.memory_bus import MemoryEventBus


def test_feature_computation_basic():
    events = [
        StreamEvent(entity_id="e1", value=10),
        StreamEvent(entity_id="e1", value=12),
        StreamEvent(entity_id="e1", value=11),
    ]
    fv = compute_features(events, "e1")
    assert fv.features["count"] == 3
    assert fv.features["mean"] > 0
    assert "std" in fv.features


def test_threshold_detector_flags_high_value():
    bus = MemoryEventBus()
    pipeline = AnomalyPipeline(bus=bus, detectors=[ThresholdDetector(max_value=50)])
    for v in [10, 11, 12]:
        pipeline.process(StreamEvent(entity_id="e1", value=v))
    alert = pipeline.process(StreamEvent(entity_id="e1", value=90))
    assert alert is not None
    assert alert.severity.value in {"high", "medium", "critical"}


def test_zscore_needs_history():
    det = ZScoreDetector(threshold=3.0)
    events = [StreamEvent(entity_id="e1", value=10 + i * 0.1) for i in range(3)]
    fv = compute_features(events, "e1")
    d = det.detect(events[-1], fv)
    assert d.is_anomaly is False


def test_spike_detector():
    events = [StreamEvent(entity_id="e1", value=10.0), StreamEvent(entity_id="e1", value=10.2)]
    fv = compute_features(events, "e1")
    fv.features["delta"] = 50.0
    fv.features["mean"] = 10.0
    fv.window_size = 2
    d = SpikeDetector(ratio_threshold=2.0).detect(events[-1], fv)
    assert d.is_anomaly is True


def test_pipeline_stats_increment():
    p = AnomalyPipeline(detectors=[ThresholdDetector(max_value=5)])
    p.process(StreamEvent(entity_id="a", value=1))
    p.process(StreamEvent(entity_id="a", value=100))
    assert p.stats.events_processed == 2
    assert p.stats.alerts_emitted >= 1


def test_bus_isolation_by_entity():
    bus = MemoryEventBus()
    bus.publish_event(StreamEvent(entity_id="x", value=1))
    bus.publish_event(StreamEvent(entity_id="y", value=2))
    assert len(bus.entity_history("x")) == 1
    assert len(bus.entity_history("y")) == 1
