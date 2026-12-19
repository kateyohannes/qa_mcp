"""Results returned by one step and one scenario."""

from typing import Literal

from pydantic import BaseModel, Field, computed_field


class Failure(BaseModel):
    kind: Literal[
        "status",
        "schema",
        "json",
        "latency",
        "extract",
        "error",
        "effect",
        "fuzz",
        "contract",
        "security",
        "stream",
        # A dependency could not be reached or watched: the check was not possible.
        "infra",
        "unverified",
    ]
    detail: str


class EffectReport(BaseModel):
    expectation: str
    met: bool
    stage: Literal["", "database", "publish", "consume", "business", "final"] = ""
    published: bool = False
    matched: list[str] = Field(default_factory=list)
    near_misses: list[str] = Field(default_factory=list)
    # "trace" | "untraced" | "": how the matches were tied to this step (see correlation_tag).
    correlation: str = ""
    unavailable: str = ""


class RedactedRequest(BaseModel):
    method: str
    url: str
    headers: dict[str, str] = Field(default_factory=dict)
    body: object | None = None


class StepResult(BaseModel):
    name: str
    ok: bool
    status: int | None = None
    elapsed_ms: float = 0
    trace_id: str = ""
    failures: list[Failure] = Field(default_factory=list)
    effects: list[EffectReport] = Field(default_factory=list)
    journey: list[dict[str, object]] = Field(default_factory=list)
    request: RedactedRequest
    response_excerpt: str = ""
    stages: dict[str, str] = Field(default_factory=dict)

    @computed_field  # type: ignore[prop-decorator]
    @property
    def verdict(self) -> str:
        kinds = {failure.kind for failure in self.failures}
        if kinds - {"infra", "unverified"}:
            return "FAIL"
        if "infra" in kinds:
            return "INFRA_ERROR"
        if "unverified" in kinds:
            if all(f.detail.startswith("observation only") for f in self.failures):
                return "OBSERVED"
            return "NOT_VERIFIED"
        return "PASS" if self.ok else "FAIL"


class ScenarioResult(BaseModel):
    scenario: str
    ok: bool
    steps: list[StepResult] = Field(default_factory=list)
    duration_ms: float
