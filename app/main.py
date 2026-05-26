import asyncio
from collections import deque
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import FastAPI, Header, HTTPException, Request, status
from fastapi.responses import ORJSONResponse

from app.config import settings
from app.metrics import (
    event_loop_lag,
    events_received,
    events_rejected,
    metrics_response,
    monitor_event_loop_lag,
    queue_depth,
)
from app.models import AcceptedResponse, DeviceEvent, RejectedResponse
from app.workers import DeviceEventWorker


class AppState:
    def __init__(self) -> None:
        self.queue: asyncio.Queue[DeviceEvent] = asyncio.Queue(maxsize=settings.queue_max_size)
        self.recent_ids: deque[str] = deque(maxlen=100_000)
        self.recent_id_set: set[str] = set()
        self.stop_event = asyncio.Event()
        self.tasks: list[asyncio.Task[None]] = []
        self.worker = DeviceEventWorker(
            queue=self.queue,
            batch_size=settings.worker_batch_size,
            flush_interval_ms=settings.worker_flush_interval_ms,
        )


state = AppState()


@asynccontextmanager
async def lifespan(app: FastAPI):
    state.tasks.append(asyncio.create_task(state.worker.run(), name="device-event-worker"))
    state.tasks.append(asyncio.create_task(monitor_event_loop_lag(state.stop_event), name="loop-lag"))

    try:
        yield
    finally:
        state.stop_event.set()
        await state.worker.stop()
        for task in state.tasks:
            task.cancel()
        await asyncio.gather(*state.tasks, return_exceptions=True)


app = FastAPI(
    title="High-Volume Device Telemetry Ingestion Service",
    version="0.1.0",
    default_response_class=ORJSONResponse,
    lifespan=lifespan,
)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
async def metrics():
    return metrics_response()


@app.post(
    "/events",
    response_model=AcceptedResponse,
    responses={
        409: {"model": RejectedResponse},
        413: {"model": RejectedResponse},
        429: {"model": RejectedResponse},
    },
    status_code=status.HTTP_202_ACCEPTED,
)
async def ingest_event(
    request: Request,
    payload: DeviceEvent,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> AcceptedResponse:
    content_length = request.headers.get("content-length")
    if content_length is not None and int(content_length) > settings.max_payload_bytes:
        events_rejected.labels(reason="payload_too_large").inc()
        raise HTTPException(
            status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail={"status": "rejected", "reason": "payload_too_large"},
        )

    dedupe_key = idempotency_key or str(payload.event_id)
    if dedupe_key in state.recent_id_set:
        events_rejected.labels(reason="duplicate").inc()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"status": "rejected", "reason": "duplicate"},
        )

    try:
        state.queue.put_nowait(payload)
    except asyncio.QueueFull:
        events_rejected.labels(reason="overloaded").inc()
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail={"status": "rejected", "reason": "overloaded"},
        ) from None

    state.recent_ids.append(dedupe_key)
    state.recent_id_set.add(dedupe_key)

    while len(state.recent_id_set) > state.recent_ids.maxlen:
        old_key = state.recent_ids.popleft()
        state.recent_id_set.discard(old_key)

    depth = state.queue.qsize()
    queue_depth.set(depth)
    events_received.inc()

    return AcceptedResponse(status="accepted", event_id=payload.event_id, queue_depth=depth)
