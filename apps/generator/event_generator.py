import random
from datetime import UTC, datetime
from uuid import uuid4

from apps.generator.models import SensorEvent


def generate_event(car_id: int) -> SensorEvent:
    return SensorEvent(
        event_id=str(uuid4()),
        event_time=datetime.now(UTC)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z"),
        car_id=car_id,
        speed=random.randint(0, 200),
        rpm=random.randint(0, 8000),
        gear=random.randint(1, 7),
    )


def generate_events(
    car_ids: list[int],
) -> list[SensorEvent]:
    return [generate_event(car_id) for car_id in car_ids]
