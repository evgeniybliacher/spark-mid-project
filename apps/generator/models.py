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
