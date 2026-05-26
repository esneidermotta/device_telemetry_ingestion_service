import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from starlette.responses import Response

from app.config import settings

events_received = Counter(
    "device_events_received_total",
    "Device events accepted by the API boundary.",
)

events_processed = Counter(
    "device_events_processed_total",
    "Device events processed by the async worker.",
)

events_rejected = Counter(
    "device_events_rejected_total",
    "Device events rejected because of validation, duplicate key, overload, or payload limits.",
    ["reason"],
)

queue_depth = Gauge(
    "device_event_queue_depth",
    "Current in-memory device event queue depth.",
)

event_loop_lag = Gauge(
    "device_event_loop_lag_seconds",
    "Observed asyncio event-loop lag in seconds.",
)

processing_seconds = Histogram(
    "device_event_processing_seconds",
    "Device event processing duration in seconds.",
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0),
)


async def monitor_event_loop_lag(stop_event: asyncio.Event) -> None:
    interval = settings.event_loop_lag_interval_ms / 1000
    expected = time.perf_counter() + interval

    while not stop_event.is_set():
        await asyncio.sleep(interval)
        now = time.perf_counter()
        lag = max(0.0, now - expected)
        event_loop_lag.set(lag)
        expected = now + interval


def metrics_response() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@asynccontextmanager
async def observe_processing_time() -> AsyncIterator[None]:
    start = time.perf_counter()
    try:
        yield
    finally:
        processing_seconds.observe(time.perf_counter() - start)
