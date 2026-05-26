import argparse
import asyncio
import statistics
import time
from datetime import UTC, datetime
from uuid import uuid4

import httpx


def build_payload(sequence: int) -> dict:
    return {
        "device_id": "press-line-07-sensor-18",
        "site_id": "plant-bogota-01",
        "event_id": str(uuid4()),
        "source_timestamp": datetime.now(UTC).isoformat(),
        "sequence": sequence,
        "kind": "temperature",
        "readings": [
            {"name": "bearing_temp", "value": 71.5, "unit": "C", "quality": 0.99},
            {"name": "motor_current", "value": 18.2, "unit": "A", "quality": 0.98},
        ],
    }


async def send_one(client: httpx.AsyncClient, url: str, sequence: int) -> float:
    start = time.perf_counter()
    response = await client.post(
        url,
        json=build_payload(sequence),
        headers={"Idempotency-Key": str(uuid4())},
    )
    response.raise_for_status()
    return (time.perf_counter() - start) * 1000


async def run(url: str, requests: int, concurrency: int) -> None:
    limits = httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency)
    timeout = httpx.Timeout(connect=2.0, read=10.0, write=2.0, pool=2.0)

    latencies: list[float] = []
    sem = asyncio.Semaphore(concurrency)

    async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
        async def guarded_send(i: int) -> None:
            async with sem:
                latencies.append(await send_one(client, url, i))

        await asyncio.gather(*(guarded_send(i) for i in range(requests)))

    latencies.sort()
    p50 = statistics.quantiles(latencies, n=100)[49]
    p95 = statistics.quantiles(latencies, n=100)[94]
    p99 = statistics.quantiles(latencies, n=100)[98]

    print(f"requests={requests} concurrency={concurrency}")
    print(f"p50={p50:.2f}ms p95={p95:.2f}ms p99={p99:.2f}ms max={max(latencies):.2f}ms")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://localhost:8080/events")
    parser.add_argument("--requests", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=100)
    args = parser.parse_args()

    asyncio.run(run(args.url, args.requests, args.concurrency))


if __name__ == "__main__":
    main()
