# Anomaly Pipeline

**Local-first real-time anomaly detection pipeline** for streaming metrics and security-style event signals.

[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

Ingest events → compute sliding-window features → run detectors → emit alerts.

Designed as a portfolio-ready, dependency-light system you can run fully offline (in-memory bus) and later plug into Redis Streams.

---

## Features

| Component | What it does |
|-----------|----------------|
| **Event bus** | In-memory pub/sub + per-entity history |
| **Features** | count, mean, std, min/max, delta, rate vs mean |
| **Detectors** | Z-score, spike, hard threshold, rate burst |
| **Alerts** | Severity-ranked, multi-detector aggregation |
| **API** | FastAPI ingest + stats + alert query |
| **CLI** | `demo`, `ingest`, `replay`, `serve` |
| **Tests + CI** | Unit tests and GitHub Actions |

---

## Quick start

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# synthetic demo with an injected spike
anomaly-pipeline demo

# replay sample JSONL
anomaly-pipeline replay examples/sample_events.jsonl

# HTTP API
anomaly-pipeline serve --port 8080
```

```bash
curl -X POST http://127.0.0.1:8080/events \
  -H 'Content-Type: application/json' \
  -d '{"entity_id":"svc_api","value":12.5}'
```

---

## Architecture

```
StreamEvent
    |
    v
MemoryEventBus (history per entity)
    |
    v
FeatureVector (sliding window)
    |
    v
Detectors (zscore / spike / threshold / rate_burst)
    |
    v
Alert (if any detector fires)
```

---

## Detectors

- **ZScoreDetector** — last value far from rolling mean
- **SpikeDetector** — large delta relative to mean magnitude
- **ThresholdDetector** — absolute ceiling
- **RateBurstDetector** — too many events in the window

All detectors share the same interface, so adding a new one is a drop-in class.

---

## Example use cases

- API latency spikes
- Transaction amount outliers (fraud-style signals)
- Request-rate bursts per user/IP
- Pairing with `netsleuth` or fraud projects as a streaming layer

---

## Limitations (honest)

- Default bus is **in-memory** (not durable; Redis backend is optional future work)
- Detectors are **rules/statistics**, not trained deep models
- No distributed exactly-once semantics — intentional for clarity

---

## Development

```bash
make install
make test
make demo
```

---

## License

MIT — Copyright (c) 2026 Alireza Hasheminasab
