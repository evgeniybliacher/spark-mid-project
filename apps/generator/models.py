"""
Telemetry Event Models
======================

Defines the domain models representing synthetic vehicle
telemetry events.

Models:
    SensorEvent:
        Represents a single vehicle sensor measurement.

Event attributes:
    - event_id
    - event_time
    - car_id
    - speed
    - rpm
    - gear

Responsibilities:
    - Define the telemetry event data contract.
    - Provide typed event attributes.
    - Support JSON serialization for Kafka messages.

Implementation:
    Uses Python dataclasses.
"""

import json
from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class SensorEvent:
    event_id: str
    event_time: str
    car_id: int
    speed: int
    rpm: int
    gear: int

    def to_json(self) -> str:
        return json.dumps(asdict(self))
