import asyncio
from pathlib import Path
import secrets

from tests.fixtures import sources
from vectorops.runner.control import client, protocol as p
from vectorops.runner.control.server import RunnerServer
from vectorops.runner.control.service import RunnerService
from vectorops.runner.runner import agent_roster, mailbox


async def next_roster(connection: client.RunnerClient) -> agent_roster.Updated:
    async with asyncio.timeout(5):
        while True:
            packet = await connection.next_event()
            if packet.event["kind"] == "agents.updated":
                return agent_roster.Updated.model_validate(packet.event)


async def test_roster_on_reconnect_and_worker_close(tmp_path: Path) -> None:
    (tmp_path / "workflows").mkdir()
    (tmp_path / "workflows/agent_turns.py").write_text(sources.read("agent_turns.py"))
    token = secrets.token_urlsafe(32)
    async with RunnerService(tmp_path) as service:
        server = RunnerServer(service, token)
        port = await server.listen()
        try:
            async with await client.RunnerClient.tcp(port, token) as first:
                await first.subscribe()
                accepted = await first.start(
                    p.Start(
                        reference="agent_turns:live_roster", idempotency_key="roster"
                    )
                )
                params = {"execution_id": accepted.execution_id}
                opened = await next_roster(first)
                assert opened.execution_id == accepted.execution_id
                (worker,) = opened.roster.agents
                assert worker.description == "Review worker"
                assert worker.status == "waiting"
                execution = await first.execution(accepted.execution_id)
                assert worker.parent_workflow_id == execution.root_workflow_id

            async with await client.RunnerClient.tcp(port, token) as second:
                await second.subscribe()
                assert (
                    agent_roster.Snapshot.model_validate(
                        await second.request("executions.agents", params)
                    )
                    == opened.roster
                )
                async with asyncio.timeout(5):
                    while not (
                        requests := await second.pending_inputs(
                            mailbox.RequestQuery(execution_id=accepted.execution_id)
                        )
                    ).requests:
                        await asyncio.sleep(0.01)
                request = requests.requests[0]
                await second.answer_input(
                    mailbox.Answer(
                        execution_id=accepted.execution_id,
                        request_id=request.request_id,
                        response="close",
                        idempotency_key="close-worker",
                    )
                )
                closed = await next_roster(second)
                assert closed.roster.revision > opened.roster.revision
                assert closed.roster.agents == ()
                assert (
                    agent_roster.Snapshot.model_validate(
                        await second.request("executions.agents", params)
                    )
                    == closed.roster
                )
                assert (await second.execution(accepted.execution_id)).status in (
                    "running",
                    "paused",
                )
        finally:
            await server.aclose()
