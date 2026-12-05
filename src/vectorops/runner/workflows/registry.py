"""Explicit public names for packaged workflows, independent of module layout."""

from collections.abc import Mapping
from types import MappingProxyType
from typing import Final

import pydantic

from vectorops.runner.api.composition import WorkflowDefinition
from vectorops.runner.workflows.agent import agent
from vectorops.runner.workflows.coding_worker import coding_worker
from vectorops.runner.workflows.coordinator import coordinator
from vectorops.runner.workflows.helper import helper, worker

WORKFLOWS: Final[Mapping[str, WorkflowDefinition[..., pydantic.JsonValue]]] = (
    MappingProxyType(
        {
            "agent": agent,
            "coding_worker": coding_worker,
            "coordinator": coordinator,
            "helper": helper,
        }
    )
)


def resolve(name: str) -> WorkflowDefinition[..., pydantic.JsonValue]:
    if name == "worker":
        return worker
    try:
        return WORKFLOWS[name]
    except KeyError:
        raise ValueError(f"unknown built-in workflow: builtin:{name}") from None
