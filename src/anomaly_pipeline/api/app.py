"""FastAPI app for ingest, stats, and alerts."""

from __future__ import annotations

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from anomaly_pipeline.core.models import Alert, PipelineStats, StreamEvent
from anomaly_pipeline.core.pipeline import AnomalyPipeline

_pipeline = AnomalyPipeline()


class IngestRequest(BaseModel):
    entity_id: str
    value: float | None = None
    event_type: str = "metric"
    payload: dict = Field(default_factory=dict)


def create_app(pipeline: AnomalyPipeline | None = None) -> FastAPI:
    global _pipeline
    if pipeline is not None:
        _pipeline = pipeline

    app = FastAPI(title="Anomaly Pipeline", version="0.1.0")

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok"}

    @app.post("/events", response_model=dict)
    def ingest(req: IngestRequest) -> dict:
        event = StreamEvent(
            entity_id=req.entity_id,
            value=req.value,
            event_type=req.event_type,
            payload=req.payload,
        )
        alert = _pipeline.process(event)
        return {
            "event_id": event.event_id,
            "anomaly": alert is not None,
            "alert": alert.model_dump(mode="json") if alert else None,
        }

    @app.get("/alerts", response_model=list[Alert])
    def list_alerts(limit: int = 50) -> list[Alert]:
        return _pipeline.bus.recent_alerts(limit=limit)

    @app.get("/events/recent")
    def list_events(limit: int = 50, entity_id: str | None = None) -> list[StreamEvent]:
        return _pipeline.bus.recent_events(limit=limit, entity_id=entity_id)

    @app.get("/stats", response_model=PipelineStats)
    def stats() -> PipelineStats:
        return _pipeline.stats

    @app.get("/entities/{entity_id}/history")
    def entity_history(entity_id: str, limit: int = 100) -> list[StreamEvent]:
        items = _pipeline.bus.entity_history(entity_id)
        if not items:
            raise HTTPException(status_code=404, detail="No events for entity")
        return items[-limit:]

    return app


app = create_app()
