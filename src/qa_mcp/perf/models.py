"""Load-test profile. The same scenario file drives k6; watchers stay off."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Stage(_Strict):
    duration: str
    target: int


class Profile(_Strict):
    executor: Literal["ramping-vus", "constant-vus", "constant-arrival-rate"]
    stages: list[Stage] = Field(default_factory=list)
    vus: int | None = None
    duration: str | None = None
    rate: int | None = None
    time_unit: str = "1s"
    pre_allocated_vus: int = 5
    max_vus: int = 20


class EventIds(_Strict):
    range: list[int]


class DataBlock(_Strict):
    event_ids: EventIds | None = None


class LoadTest(_Strict):
    load_test: str
    scenario: str
    env: str
    profile: Profile
    thresholds: dict[str, list[str]] = Field(default_factory=dict)
    data: DataBlock = Field(default_factory=DataBlock)
    sanity: int = 0
    # Run the post-load sample with `journey: auto` on every step whose route is on the
    # service map, so a green load test can't hide a broken event chain.
    sanity_journey: bool = True
    # Before the post-load sample, wait up to this long for the flow's Kafka consumer groups
    # to catch up. Undrained lag fails the sample with the lag figures (not a hop timeout).
    sanity_drain: str = "60s"
    tolerance: float = 0.15
