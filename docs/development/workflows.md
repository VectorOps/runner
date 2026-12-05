# Write and compose workflows

Write workflows as async Python functions. Use recorded activities for external
work and decorated child workflows for independent units of orchestration.
Completed operations replay saved results instead of repeating their effects.

## Start with a function

Save `.voc/workflows/greeting.py` in your project:

```python
async def main(ctx, name: str = "world") -> str:
    return f"Hello, {name}!"
```

From an [installed checkout](../../README.md#install), run:

```bash
uv run vops-runner start greeting:main --input '{"name":"Ada"}'
```

The runner injects `ctx`; callers supply only business arguments. Inputs and results
must be JSON-compatible. Keep filesystem access, network requests, randomness, and
current time inside [activities](activities.md). Ordinary helpers do not create
recorded boundaries just because they are async.

## Contents

- [Direct child calls](#direct-child-calls)
- [References and discovery](#references-and-discovery)
- [LLM tools](#llm-tools)
- [Validated workflow choices](#answer-with-a-workflow-choice)
- [Workflow contracts](#workflow-contracts)
- [Concurrent children](#concurrent-activities-and-children)
- [Streaming events](#streaming-step-events)

## Direct child calls

```python
from vectorops.runner.api.composition import workflow
from vectorops.runner.runner.context import WorkflowExecutionContext


@workflow()
async def child(ctx: WorkflowExecutionContext, text: str) -> str:
    return text.upper()


@workflow()
async def parent(ctx: WorkflowExecutionContext, text: str) -> str:
    return await child(text)
```

The executor injects the first context parameter and records spawn and join operations internally.
Business arguments are bound by name, default values are applied, and JSON-compatible inputs are persisted.
An explicit decorator name is optional; the default comes from the function's module or workspace filename and function name.
Persistence uses the source file or importable module and function name, not a serialized callable.
Module-level functions with named business parameters are supported; closures, positional-only business arguments, and variadic inputs are rejected.

Workspace roots can remain undecorated async functions or use the same decorator.
Importable library functions are resolved by the executor through `python:<module>:<function>` references.
Raw async helpers remain ordinary Python calls and do not create child histories.

## References and discovery

All runner entry points use one explicit reference: `foo/bar:buzz` resolves
`workflows/foo/bar.py` and its `buzz` callable. Paths are relative to the configured
workflows directory, extensionless, and slash-separated. The callable is required.
Absolute paths, traversal, escaping symlinks, `.py` suffixes, and the former
`workspace:` form are rejected. Library references use `python:package.module:main`.
The runner, child spawning, CLI, and control protocol use the same format; split
file/callable arguments and implicit callable defaults are not supported.

```python
from pathlib import Path
from vectorops.runner.runner.workflow import WorkflowRunner

async def run():
    runner = WorkflowRunner(Path("/path/to/workspace"))
    project = await runner.project()
    descriptor = await project.resolver.describe("foo/bar:buzz")
    return await runner.run(descriptor.reference, input={"text": "hello"})
```

Add `description="..."` to `@workflow` to explain its purpose. Discovery returns
a `WorkflowDescriptor` with `reference`, display `name`, optional `description`,
contract `kind` and `version`, and `input_schema`. Inputs exclude the injected
context parameter. Undecorated async entry points are discoverable too.

Set `@workflow(hidden=True)` to hide a workflow from the UI dropdown and workflow
catalog listings and searches. The default is `hidden=False`. Hidden workflows
remain describable and runnable by explicit reference and callable as child
workflows; this flag controls visibility, not authorization.

Discovery resolves references on demand, without a registration step or directory
scan. Newly generated files are available immediately. A runner shares a resolver
across executions. Each source file is imported once until its filesystem
fingerprint changes; unchanged files are not reread or parsed. Changed files are
hashed before reimporting, so timestamp-only changes reuse the loaded definition.
Concurrent resolutions share the cache. Missing files are not negatively cached,
and broken updates fail rather than using a stale definition.

Use `await project.resolver.invalidate(reference)` to evict one file, or
`await project.resolver.invalidate()` to clear all workspace entries. This cache
does not track transitive imports; library and helper imports follow normal Python
import caching. Imports execute trusted Python code, not sandboxed metadata parsing.
Already selected callables remain stable while running; subsequent resolutions see
updates. Arbitrary source changes are not made replay-safe by caching.

## LLM tools

Import `llm` for conversations and `tools` for tool factories and contracts:

```python
from vectorops.runner.api import llm, tools
```

The `tools` module exposes factories and contracts. Importing it registers built-in
factories, but does not create resources or grant permissions. Pass selected bindings
to `LLM.run(tools=[...])`, or load a [named collection](../config/tool-collections.md).
Configure [model settings](../config/llm.md) and credentials before running LLM code.

| Entry point | Purpose |
| --- | --- |
| `tools.apply_patch_tool(service=None, format="v4a", approval=None)` | Patch binding; defaults to the activity's target. Formats are `v4a` or `patch` (SEARCH/REPLACE). |
| `await tools.subworkflow_tool(references, name="subworkflow", approval=None)` | Async factory exposing an explicit set of child workflows. |
| `tools.Tool` | Construct a custom tool from a Pydantic argument model and async callback. |
| `tools.ToolBinding`, `tools.WorkflowToolBinding` | Contracts for activity-backed and workflow-composed tools. |
| `tools.ToolResponse`, `tools.ToolExecutionError` | Return tool results or report execution errors. |
| `tools.ToolApproval`, `tools.ToolApprovalResponse` | Approval configuration and response schema. |
| `tools.invoke_tool` | Invoke a binding through the existing recorded approval/execution machinery. |

The default patch binding uses the workflow's target. Create it once and reuse it
within that target; do not share a binding across different target environments:

```python
from vectorops.runner.api import llm, tools


async def edit(conversation: llm.LLM):
    return await conversation.run(tools=[tools.apply_patch_tool()])
```

Trusted integrations can explicitly supply `PatchService(root: Path)` from
`vectorops.runner.patch`. See [local targets and patching](target-environments.md).

### Subworkflow tools

```python
from vectorops.runner.api import llm, tools

async def agent(ctx, prompt: str):
    tool = await tools.subworkflow_tool(["research:main", "reports:summary"])
    conversation = llm.LLM("agent")
    conversation.add_user_message(prompt)
    answer = await conversation.run(tools=[tool])
    return answer.model_dump(mode="json")
```

The async factory returns a ready binding, with available workflow descriptions
and input schemas in its tool definition. `LLM.run` continues to accept bindings,
not bare implementation callables or unawaited factories. Ordinary `Tool`
construction remains synchronous.

The tool accepts `reference` and an `input` object (default `{}`). The supplied
list is a strict, nonempty allowlist with no duplicates. JSON Schema validation
checks inputs before policy evaluation or host approval. Creating a file does not
grant permission: call the factory again with an updated list to expose it.
Descriptor snapshots are recorded as `workflow.describe` activities, so replay
does not rediscover historical metadata from the current filesystem.

Subworkflow calls use a recorded policy/approval gate followed by durable
`workflow.spawn` and `workflow.join` operations. Child execution is not hidden
inside a tool activity. Results are JSON text; child failures are tool errors.
Cancellation, storage failures, and replay mismatches propagate. A completed
replay reuses both the approval gate and child result without running them again.
Custom workflow-side tools can implement `tools.WorkflowToolBinding`; their
`execute_workflow` method must keep nondeterministic work inside activities.

### Persistent workers

Declare `agent_task_schema` to opt a workflow into persistent delegation. This
JSON Schema describes mailbox tasks, not workflow entry arguments. The worker
must be able to start without entry arguments. Use `ctx.mailbox.receive("tasks")`
and `ctx.agent.reply(task, result)` to implement the loop:

```python
from vectorops.runner.api import composition
from vectorops.runner.runner.context import WorkflowExecutionContext


@composition.workflow(
    kind="example.counter",
    agent_task_schema={
        "type": "object",
        "properties": {"value": {"type": "integer"}},
        "required": ["value"],
        "additionalProperties": False,
    },
)
async def counter(ctx: WorkflowExecutionContext) -> None:
    total = 0
    while True:
        task = await ctx.mailbox.receive("tasks")
        total += int(str(task.input["value"]))
        await ctx.agent.reply(task, {"total": total})
```

A reply publishes one result and does not wait for the parent to read it. Runner
reports uncaught worker failures to the owning parent. Idle workers wait without
polling. `stop_agent` closes the worker; it cannot be sent another task.
`start_agent` rejects an undeclared worker or an invalid task before spawning.
`send_agent` validates follow-ups against the schema saved when the worker was
spawned. Use `start_agent`, not `run_agent`, for declared workers.
Configure custom references alongside `builtin:worker` in the
[persistent-agent allowlist](../config/tool-collections.md#defaults-and-overrides).

## Answer with a workflow choice

Use `LLM.run_with_choice` on an existing conversation to return a `ChoiceResult`
with `answer` and `choice`. Choices map stable names to descriptions. Like
`LLM.run`, this loop executes in the caller's persistent workflow context and
records individual generations and tool executions; it is not a catalog entry
or a separate child workflow.

```python
from vectorops.runner.api import llm


async def review(conversation: llm.LLM, task: str) -> llm.ChoiceResult:
    conversation.add_user_message(task)
    return await conversation.run_with_choice(
        choices={"ready": "Ready to proceed", "blocked": "Needs more information"},
        max_retries=2,
    )
```

The method reuses the LLM's history, settings, provider, compaction, usage
accounting, and inbox. Pass ordinary tool bindings with `tools` and optional
dynamic bindings with `tool_set`, just as with `run`. Tool execution retains
the existing approval, concurrency, and error handling behavior.

The loop temporarily appends completion instructions to the system prompt and requires one
`__finish_choice__` call containing a nonblank answer and an allowed choice.
That tool name is reserved. Mixed finish/work calls and multiple finish calls are
rejected without executing any of those calls. The original system prompt is
restored on success, failure, or cancellation. Accepted and rejected control calls
receive tool results in conversation history, allowing later calls on the same LLM.

`max_rounds` inherits the LLM configuration when omitted and limits all loop rounds,
including repairs, just as with `run`.
`max_retries` defaults to 2 and allows 0 through 20 completion repairs after the
first missing or invalid finish. During repairs only the finish tool is offered;
ordinary tool calls are rejected without execution. Exhaustion raises
`llm.ChoiceLimitError` or `RoundLimitError`. Provider retries remain independently
configured. Choice names must contain only letters, digits, underscores, or hyphens.

Partial response content is withheld for this call, but progress heartbeats are retained.
Raw completed responses, including control calls and rejected attempts, remain
available in activity history and diagnostic events; they are not private data.
The caller receives only the validated answer and choice, without a control-tool
envelope. Replay reconstructs the loop from recorded generations and tool results
rather than repeating completed work. Use `result.model_dump(mode="json")` when
returning the result across a workflow boundary.

## Workflow contracts

The workflow decorator accepts the same `kind`, `namespace`, and positive `version` options as [activity contracts](activities.md#payload-contracts).
Root and child configurations persist their contract metadata before executing.
The default workflow kind is `workflow`, and the default version is `1`, including older records without these fields.
For example, `@workflow(kind="customer.acme.chat.turn", version=2)` declares the contract for the workflow input and final result.
Changing a recorded workflow's kind is rejected when that workflow executes.
New executions use the declared version, while `ctx.version` retains the persisted
version on replay. Gate incompatible orchestration changes on `ctx.version` and
keep the legacy branch available for existing executions. A version bump does not
migrate history or force completed work to execute again.
Structural operation kinds remain `workflow.spawn`, `workflow.join`, `workflow.complete`, and `workflow.resume`.
A spawn references the independently stored child configuration containing its kind and version.

An LLM turn can be a child workflow containing model invocation and tool execution activities, returning the last assistant message.
A chat workflow can repeatedly accept input and call that turn workflow.
Clients can flatten child activity histories for chat rendering while retaining workflow identity for grouping.
Render the returned final message only once, not again for join or completion bookkeeping.
Select specialized renderers by operation kind and version; unknown contracts can display the operation name, input, current state or result, and structured error.
Refreshing a step snapshot updates its existing entry rather than appending another message.

## Concurrent activities and children

```python
import asyncio
from vectorops.runner.api.composition import workflow
from vectorops.runner.runner.context import WorkflowExecutionContext


@workflow()
async def child(ctx: WorkflowExecutionContext, text: str) -> str:
    return text.upper()


@workflow()
async def parent(ctx: WorkflowExecutionContext) -> list[str]:
    return list(await asyncio.gather(child("alpha"), child("beta")))
```

Use decorated children for independently progressing parallel workers. Each child
owns its history and replay position. A plain helper, even one that creates an LLM,
stays in the caller's history. Do not rely on ordinary concurrent helper scheduling
to reproduce subsequent operation order on replay.

Use `asyncio.gather` or `TaskGroup` with decorated child calls. Create children in a
deterministic input order and avoid shared mutable orchestration state. External
I/O and wall-clock decisions still belong in activities. Raw timers and unrecorded
first-completed races are not durable workflow decisions.

For explicit references and recorded completion-order selection:

```python
async def collect(ctx: WorkflowExecutionContext):
    handles = [
        await ctx.spawn_workflow("worker:main", input={"text": text})
        for text in ["alpha", "beta"]
    ]
    results = []
    while handles:
        completion = await ctx.next_completed(handles)
        handles.remove(completion.handle)
        if completion.outcome.kind == "completed":
            results.append(completion.outcome.result)
    return results
```

This example assumes a `worker:main` workflow accepting `text`. `next_completed`
records selection by committed completion order and returns failed or cancelled
outcomes too. Handle those according to your application instead of silently
treating them as successes. Remove a selected handle before the next call.

`await handle` returns an outcome from one explicitly spawned child;
`ctx.join_workflows(handles)` joins a batch. Cancelling these observers does not
cancel their children. Use `ctx.cancel_workflows(handles, reason="...")` and await
cleanup to cancel them explicitly.

For new workflow instances, cancelling a task that owns a decorated child call
requests durable child cancellation and waits for cleanup. Older instances without
`child_cancellation_version=1` retain wait-only cancellation. Cancellation is
cooperative, cannot undo completed effects, and can be delayed by child code.
Runner shutdown suspension preserves resumable waits rather than cancelling them.

Version-gate changes that move inline work into children. Recorded result-delivery
order does not make arbitrary asyncio scheduling or external side effects replay-safe.

## Streaming step events

Pass an optional synchronous `event_sink` callback to `WorkflowRunner` to observe executor step snapshots.
Events include execution identity and a complete step record, with kinds `step.created`, `step.updated`, `step.completed`, and `step.failed`.
Activity creation and updates reference the same step ID; progress updates are not additional history steps.
Result delivery adds a separate `workflow.resume` step without duplicating the result payload.
Nested activity events reach the same execution sink.

The executor emits events after history accepts a write.
Buffered streaming snapshots are immediately observable but are not necessarily committed to SQLite yet.
Terminal outcomes are persisted before their events are delivered.
Sink exceptions are logged without changing workflow execution; callbacks should remain nonblocking.

Workflows await only final results, not progress events.
Completed replay does not re-emit historical updates.
There is no subscription queue or progress iterator in the workflow authoring API.

## Related

- [Activity context and idempotency](activities.md)
- [Configuration reads](configuration.md)
- [Control protocol](../reference/control-protocol.md)
- [Saved-execution compatibility](../reference/compatibility.md)