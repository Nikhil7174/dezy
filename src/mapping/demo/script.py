from dataclasses import dataclass
from datetime import datetime, timedelta

# Points on segment s-ew-2, spaced far enough apart that a 40 m closure match
# does not merge one scenario into another.
ANCHORS = {
    "closure": (12.9716, 77.5957),
    "duplicate": (12.9716, 77.5933),
    "single": (12.9716, 77.5939),
    "drive": (12.9716, 77.5945),
    "late": (12.9716, 77.5951),
}


@dataclass(frozen=True)
class Step:
    vehicle_id: str
    type: str
    action: str
    lat: float
    lng: float
    observation_id: str
    captured_at: datetime
    detection_confidence: float = 0.8
    accuracy_m: float = 4.2
    heading_deg: float = 90
    pause: float = 0.05


@dataclass(frozen=True)
class Wave:
    steps: tuple[Step, ...]
    until: str | None = None
    lng: float | None = None


def scenario_names() -> tuple[str, ...]:
    return ("closure", "duplicate", "single", "drive", "late")


def build_scenario(name: str, now: datetime, wave: int | None = None) -> tuple[Wave, ...]:
    if name == "closure":
        return (_presents("closure", ["veh-a", "veh-b", "veh-c"], now, until="ACTIVE", pause=0.2),)
    if name == "duplicate":
        lat, lng = ANCHORS["duplicate"]
        step = _step("veh-dup", "dup-obs-1", "PRESENT", lat, lng, now, pause=0)
        return (Wave(steps=tuple(step for _ in range(10)), until="CANDIDATE", lng=lng),)
    if name == "single":
        lat, lng = ANCHORS["single"]
        steps = tuple(
            _step("veh-solo", f"single-{index}", "PRESENT", lat, lng, now)
            for index in range(1, 6)
        )
        return (Wave(steps=steps, until="CANDIDATE", lng=lng),)
    if name == "drive":
        lat, lng = ANCHORS["drive"]
        presents = tuple(
            _step(f"veh-d{index}", f"drive-p-{now.timestamp()}-{index}", "PRESENT", lat, lng, now, pause=0.05)
            for index in range(1, 4)
        )
        # Two opposing passes drop an active closure to disputed. The third retires it.
        dispute = tuple(
            _step(f"veh-o{index}", f"drive-a-{now.timestamp()}-{index}", "ABSENT", lat, lng, now, pause=0.05)
            for index in range(1, 3)
        )
        resolve = tuple(
            _step(f"veh-r{index}", f"drive-r-{now.timestamp()}-{index}", "ABSENT", lat, lng, now, pause=0.05)
            for index in range(1, 4)
        )
        waves = (
            Wave(steps=presents + dispute, until="DISPUTED", lng=lng),
            Wave(steps=resolve, until="RETIRED", lng=lng),
        )
        if wave is None:
            return waves
        return (waves[wave - 1],)
    if name == "late":
        lat, lng = ANCHORS["late"]
        presents = tuple(
            _step(f"veh-l{index}", f"late-{index}", "PRESENT", lat, lng, now)
            for index in range(1, 4)
        )
        absent = _step(
            "veh-old",
            f"late-old-{now.timestamp()}",
            "ABSENT",
            lat,
            lng,
            now - timedelta(days=2),
            pause=0,
        )
        return (
            Wave(steps=presents, until="ACTIVE", lng=lng),
            Wave(steps=(absent,), until="ACTIVE", lng=lng),
        )
    raise KeyError(name)


def _presents(anchor: str, vehicles: list[str], now: datetime, *, until: str, pause: float) -> Wave:
    lat, lng = ANCHORS[anchor]
    steps = tuple(
        _step(vehicle, f"{anchor}-{vehicle}", "PRESENT", lat, lng, now, pause=pause)
        for vehicle in vehicles
    )
    return Wave(steps=steps, until=until, lng=lng)


def _step(vehicle, observation_id, action, lat, lng, captured_at, pause: float = 0.05) -> Step:
    return Step(
        vehicle_id=vehicle,
        type="ROAD_CLOSURE",
        action=action,
        lat=lat,
        lng=lng,
        observation_id=observation_id,
        captured_at=captured_at,
        pause=pause,
    )
