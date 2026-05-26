import asyncio
from collections.abc import Iterable

from app.metrics import events_processed, observe_processing_time, queue_depth
from app.models import DeviceEvent


class DeviceEventWorker:
    def __init__(self, queue: asyncio.Queue[DeviceEvent], batch_size: int, flush_interval_ms: int):
        self._queue = queue
        self._batch_size = batch_size
        self._flush_interval = flush_interval_ms / 1000
        self._stop_event = asyncio.Event()

    async def run(self) -> None:
        while not self._stop_event.is_set():
            batch = await self._collect_batch()
            if not batch:
                continue

            async with observe_processing_time():
                await self._process_batch(batch)

            events_processed.inc(len(batch))
            queue_depth.set(self._queue.qsize())

    async def stop(self) -> None:
        self._stop_event.set()

    async def _collect_batch(self) -> list[DeviceEvent]:
        batch: list[DeviceEvent] = []

        try:
            first = await asyncio.wait_for(self._queue.get(), timeout=self._flush_interval)
            batch.append(first)
        except TimeoutError:
            return batch

        while len(batch) < self._batch_size:
            try:
                batch.append(self._queue.get_nowait())
            except asyncio.QueueEmpty:
                break

        return batch

    async def _process_batch(self, batch: Iterable[DeviceEvent]) -> None:
        # Replace this with real enrichment, storage, or device signal processing.
        # Keep this function async only for I/O-bound work.
        # CPU-heavy work should go to another process or service boundary.
        await asyncio.sleep(0)
        for _ in batch:
            pass
