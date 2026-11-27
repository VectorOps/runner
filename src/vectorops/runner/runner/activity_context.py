"""Runtime identity supplied explicitly to activity implementations."""

from dataclasses import dataclass, field
from collections.abc import Awaitable, Callable
from typing import Optional
from uuid import UUID

from vectorops.runner import tool_safety
from vectorops.runner.authentication.service import AuthenticationService
from vectorops.runner.environment.local import LocalEnvironment
from vectorops.runner.mcp.runtime import MCPRuntime
from vectorops.runner.runner.mailbox import Mailbox
from vectorops.runner.runner.resources import CleanupRegistry
from vectorops.runner.runner.errors import AuthorizationPersistenceError
from vectorops.runner.runner.scheduler import Scheduler
from vectorops.runner.worktrees.runtime import ExecutionTargets


@dataclass(frozen=True)
class ActivityExecutionContext:
    execution_id: Optional[str]
    workflow_id: str
    step_id: str
    mailbox: Optional[Mailbox] = field(default=None, compare=False, repr=False)
    authentication: Optional[AuthenticationService] = field(
        default=None, compare=False, repr=False
    )
    environment: Optional[LocalEnvironment] = field(
        default=None, compare=False, repr=False
    )
    resources: Optional[CleanupRegistry] = field(
        default=None, compare=False, repr=False
    )
    mcp: Optional[MCPRuntime] = field(default=None, compare=False, repr=False)
    authorized: bool = False
    persist_authorization: Optional[Callable[[], Awaitable[None]]] = field(
        default=None, compare=False, repr=False
    )
    created_at: Optional[str] = None
    scheduler: Scheduler = field(default_factory=Scheduler, compare=False, repr=False)
    authorization_rule_id: Optional[UUID] = None
    persist_authorization_decision: Optional[
        Callable[[bool, UUID], Awaitable[None]]
    ] = field(default=None, compare=False, repr=False)
    targets: Optional[ExecutionTargets] = field(default=None, compare=False, repr=False)
    safety_assessment: Optional[tool_safety.Assessment] = None
    persist_safety_assessment: Optional[
        Callable[[tool_safety.Assessment], Awaitable[None]]
    ] = field(default=None, compare=False, repr=False)
    project_read_only: bool = False

    async def record_safety_assessment(
        self, assessment: tool_safety.Assessment
    ) -> None:
        if self.persist_safety_assessment is None:
            raise AuthorizationPersistenceError(
                "safety assessment persistence is unavailable"
            )
        try:
            await self.persist_safety_assessment(assessment)
        except Exception as exc:
            raise AuthorizationPersistenceError(
                "cannot persist tool safety assessment"
            ) from exc

    async def record_authorization_decision(
        self, approved: bool, rule_id: UUID
    ) -> None:
        if self.persist_authorization_decision is None:
            raise AuthorizationPersistenceError(
                "authorization persistence is unavailable"
            )
        try:
            await self.persist_authorization_decision(approved, rule_id)
        except Exception as exc:
            raise AuthorizationPersistenceError(
                "cannot persist tool authorization"
            ) from exc

    async def record_authorization(self) -> None:
        if self.persist_authorization is None:
            raise AuthorizationPersistenceError(
                "authorization persistence is unavailable"
            )
        try:
            await self.persist_authorization()
        except Exception as exc:
            raise AuthorizationPersistenceError(
                "cannot persist tool authorization"
            ) from exc
