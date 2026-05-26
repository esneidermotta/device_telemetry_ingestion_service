# High-Volume Device Telemetry Ingestion Service

This repository is an anonymized version of a Python backend service I built for ingesting high-volume telemetry from industrial hardware devices.

The original system received frequent sensor payloads from distributed devices, validated the API contract, protected the async request path from slow downstream work, and exposed operational metrics for queue pressure, event-loop lag, processing time, and rejection reasons.

The main production issue was not average CPU usage. CPU and memory looked acceptable during normal tests, but p95/p99 latency increased during traffic bursts because async handlers were doing too much work inside the request path.

## Problem Modeled

Industrial hardware devices send frequent telemetry events into a backend service.

Each event must be validated, deduplicated, accepted quickly, and then processed without blocking the HTTP event loop.

The system must stay predictable when the intake rate is higher than the processing rate.

Common production risks handled in this sample:

- hidden synchronous calls inside async request handlers
- large Pydantic conversions in the hot path
- downstream waits without strict timeouts
- unbounded queue growth during traffic bursts
- duplicate device messages after retry
- weak visibility into event-loop lag and queue pressure
- p99 latency spikes while average CPU and memory look normal

## Architecture

The HTTP request path is intentionally small:

1. validate the API contract with Pydantic v2
2. enforce idempotency
3. place the payload into a bounded async queue
4. return `202 Accepted`

The worker path handles batch processing separately.

In the original project, slower validation and enrichment work did not belong inside the request path. This design keeps CPU-heavy or slow downstream work behind a worker boundary so the asyncio event loop stays responsive.

The worker boundary can be replaced with:

- separate Python worker processes
- Kafka / NATS / Redis stream consumers
- multiprocessing for CPU-bound validation
- a Rust/C++ extension for expensive device signal processing
- an internal enrichment service behind an API

## Backpressure and Failure Behavior

The queue has a fixed maximum size.

When the service is overloaded, it returns a controlled `429 Too Many Requests` instead of allowing memory growth or letting requests pile up until p99 latency collapses.

Duplicate payloads are rejected with `409 Conflict` using an idempotency key or event ID.

Oversized payloads are rejected with `413 Payload Too Large`.

This gives device gateways a clear signal and keeps the service alive during burst traffic.

## Observability

Prometheus metrics are exposed at:

```text
GET /metrics
```

Included metrics:

- `device_events_received_total`
- `device_events_processed_total`
- `device_events_rejected_total`
- `device_event_queue_depth`
- `device_event_loop_lag_seconds`
- `device_event_processing_seconds`

These metrics are meant to answer practical production questions:

- Is the event loop blocked?
- Is the queue growing?
- Are workers falling behind?
- Are rejections caused by overload, duplicate events, or payload size?
- Is latency coming from Python runtime, downstream pressure, or serialization cost?

## Type and API Boundary

The API uses Pydantic v2 models with explicit field limits and `extra="forbid"`.

The purpose is to keep the external device contract strict without allowing random payload shape changes to leak into the processing layer.

In a real service, I would also enforce `mypy --strict` in CI and keep internal processing models separate from transport models when serialization cost becomes important.

## Running Locally

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
uvicorn app.main:app --host 0.0.0.0 --port 8080 --workers 1
```

Health check:

```bash
curl http://localhost:8080/health
```

Metrics:

```bash
curl http://localhost:8080/metrics
```

## Running with Docker

```bash
docker compose up --build
```

The Docker setup runs the API with uvicorn and exposes port `8080`.

## Example Payload

```bash
curl -X POST http://localhost:8080/events   -H "Content-Type: application/json"   -H "Idempotency-Key: demo-001"   -d '{
    "device_id": "press-line-07-sensor-18",
    "site_id": "plant-bogota-01",
    "event_id": "11111111-1111-1111-1111-111111111111",
    "source_timestamp": "2026-05-26T12:00:00Z",
    "sequence": 1,
    "kind": "temperature",
    "readings": [
      {
        "name": "bearing_temp",
        "value": 71.5,
        "unit": "C",
        "quality": 0.99
      }
    ]
  }'
```

Expected response:

```json
{
  "status": "accepted",
  "event_id": "11111111-1111-1111-1111-111111111111",
  "queue_depth": 1
}
```

## Load Test

```bash
python scripts/load_test.py   --url http://localhost:8080/events   --requests 5000   --concurrency 200
```

The load script reports p50, p95, p99, and max latency.

The goal is not to claim a fake benchmark. The goal is to make tail latency visible and force the service to show backpressure behavior under concurrent load.

## Important Design Choices

### Async for I/O-bound work

The API is async because request handling, queueing, and downstream calls are usually I/O-bound.

### Separate CPU-heavy work

CPU-heavy validation, enrichment, or signal processing should not run inside the event loop. It should be moved to another process, worker pool, or service boundary.

### Bounded queue

The queue is intentionally bounded. Unbounded queues hide overload until memory or latency fails.

### Small request path

The request path avoids expensive processing work. It validates, deduplicates, enqueues, and returns.

### Metrics before guessing

The service exposes queue depth, event-loop lag, processing time, rejection counts, and payload counters so production issues can be diagnosed by signal, not by guess.

## What I Would Add in a Real Deployment

- OpenTelemetry distributed tracing
- per-dependency timeout and retry policies
- circuit breakers around downstream services
- structured JSON logs with request IDs
- Kubernetes readiness/liveness probes
- HPA based on queue depth and p95/p99 latency
- real persistence layer or message broker
- CI checks for `ruff`, `mypy --strict`, and tests
- sustained load tests in the deployment pipeline

## Repository Purpose

This repository is a compact proof of how I think about Python backend services under high concurrency:

- protect the event loop
- control memory growth
- keep data contracts strict
- expose operational metrics
- return predictable overload responses
- keep CPU-heavy work outside the hot path
