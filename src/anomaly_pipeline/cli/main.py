"""CLI for the anomaly pipeline."""

from __future__ import annotations

import json
import random
from pathlib import Path

import typer
from rich.console import Console
from rich.table import Table

from anomaly_pipeline.core.models import StreamEvent
from anomaly_pipeline.core.pipeline import AnomalyPipeline

app = typer.Typer(help="Real-time anomaly detection pipeline")
console = Console()


@app.command()
def demo(
    n: int = typer.Option(40, help="Number of synthetic events"),
    seed: int = typer.Option(42, help="RNG seed"),
) -> None:
    """Run a synthetic demo with a clear spike anomaly."""
    random.seed(seed)
    pipeline = AnomalyPipeline()
    events: list[StreamEvent] = []
    for i in range(n - 3):
        events.append(StreamEvent(entity_id="user_1", value=random.uniform(8, 12)))
    events.append(StreamEvent(entity_id="user_1", value=80.0))
    events.append(StreamEvent(entity_id="user_1", value=95.0))
    events.append(StreamEvent(entity_id="user_1", value=120.0))

    alerts = pipeline.process_many(events)
    table = Table(title="Demo Alerts")
    table.add_column("Entity")
    table.add_column("Severity")
    table.add_column("Message")
    for a in alerts:
        table.add_row(a.entity_id, a.severity.value, a.message[:80])
    console.print(table)
    console.print(f"Events={pipeline.stats.events_processed} Alerts={pipeline.stats.alerts_emitted}")


@app.command()
def ingest(
    entity_id: str = typer.Argument(...),
    value: float = typer.Argument(...),
) -> None:
    """Ingest a single event and print any alert."""
    pipeline = AnomalyPipeline()
    alert = pipeline.process(StreamEvent(entity_id=entity_id, value=value))
    if alert:
        console.print(alert.model_dump_json(indent=2))
    else:
        console.print("[green]No anomaly[/green]")


@app.command()
def replay(
    path: Path = typer.Argument(..., help="JSONL file of events"),  # noqa: B008
) -> None:
    """Replay events from a JSONL file (one StreamEvent JSON per line)."""
    pipeline = AnomalyPipeline()
    alerts = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        event = StreamEvent.model_validate(json.loads(line))
        alert = pipeline.process(event)
        if alert:
            alerts.append(alert)
    console.print(f"Processed file. Alerts={len(alerts)} Stats={pipeline.stats.model_dump()}")


@app.command()
def serve(
    host: str = "127.0.0.1",
    port: int = 8080,
) -> None:
    """Start the FastAPI server."""
    import uvicorn

    uvicorn.run("anomaly_pipeline.api.app:app", host=host, port=port, reload=False)


if __name__ == "__main__":
    app()
