from datetime import UTC, datetime
from uuid import uuid4

from fastapi.testclient import TestClient

from app.main import app


def payload() -> dict:
    return {
        "device_id": "press-line-07-sensor-18",
        "site_id": "plant-bogota-01",
        "event_id": str(uuid4()),
        "source_timestamp": datetime.now(UTC).isoformat(),
        "sequence": 1,
        "kind": "temperature",
        "readings": [
            {"name": "bearing_temp", "value": 71.5, "unit": "C", "quality": 0.99},
        ],
    }


def test_ingest_accepts_valid_payload() -> None:
    with TestClient(app) as client:
        response = client.post("/events", json=payload(), headers={"Idempotency-Key": str(uuid4())})

    assert response.status_code == 202
    assert response.json()["status"] == "accepted"


def test_ingest_rejects_duplicate_key() -> None:
    key = str(uuid4())

    with TestClient(app) as client:
        first = client.post("/events", json=payload(), headers={"Idempotency-Key": key})
        second = client.post("/events", json=payload(), headers={"Idempotency-Key": key})

    assert first.status_code == 202
    assert second.status_code == 409
