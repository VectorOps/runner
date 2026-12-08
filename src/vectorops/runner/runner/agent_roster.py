"""Read-only snapshots of the child workflows available in a live execution."""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict


class Entry(BaseModel):
    model_config = ConfigDict(frozen=True)
    workflow_id: str
    parent_workflow_id: str
    reference: str
    name: Optional[str] = None
    description: Optional[str] = None
    status: Literal["waiting", "queued", "running"]


class Snapshot(BaseModel):
    model_config = ConfigDict(frozen=True)
    revision: int
    agents: tuple[Entry, ...] = ()


class Updated(BaseModel):
    kind: Literal["agents.updated"] = "agents.updated"
    execution_id: str
    roster: Snapshot


class AgentRosters:
    def __init__(self, emit: Optional[Callable[[Updated], None]]) -> None:
        self._emit = emit
        self._revision = 0
        self._snapshots: dict[str, Snapshot] = {}

    def snapshot(self, execution_id: str) -> Snapshot:
        return self._snapshots.get(execution_id) or Snapshot(revision=self._revision)

    @contextmanager
    def track(self, execution_id: str) -> Iterator[Callable[[tuple[Entry, ...]], None]]:
        active = True

        def publish(agents: tuple[Entry, ...]) -> None:
            if not active or self.snapshot(execution_id).agents == agents:
                return
            self._revision += 1
            snapshot = Snapshot(revision=self._revision, agents=agents)
            if agents:
                self._snapshots[execution_id] = snapshot
            else:
                self._snapshots.pop(execution_id, None)
            if self._emit is not None:
                self._emit(Updated(execution_id=execution_id, roster=snapshot))

        try:
            yield publish
        finally:
            publish(())
            active = False
