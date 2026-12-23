from typing import Literal

from langgraph.graph import MessagesState
from typing_extensions import TypedDict

Route = Literal["Investigador", "Analista", "Sintesis"]


class Evidence(TypedDict):
    units: int
    source: str


class Analysis(TypedDict):
    delta: int
    percent: float | None


class ResearchInput(TypedDict):
    pending: list[str]
    archive: bool


class AnalystInput(TypedDict):
    periods: list[str]
    evidence: dict[str, Evidence]


class State(MessagesState, ResearchInput, AnalystInput):
    analysis: Analysis | None
    next_agent: Route
    steps: int
    task_completed: bool
    reason: str
    batch: dict[str, Evidence]
