# Asynchronous persistent subagents

Status: design proposal. New names and records are illustrative; existing Runner APIs are identified separately.

## Contents

- [Goals and scope](#goals-and-scope)
- [Tool and workflow APIs](#tool-and-workflow-apis)
- [Data model](#data-model)
- [Synchronization and delivery](#synchronization-and-delivery)
- [Automatic worker failure delivery](#automatic-worker-failure-delivery)
- [Restart and deterministic replay](#restart-and-deterministic-replay)
- [History forks](#history-forks)
- [Implementation and verification](#implementation-and-verification)

## Goals and scope

Let a parent LLM delegate work, keep reasoning while children run, and respond to each result as it arrives. A persistent subagent is a child workflow with its own durable history. It completes many tasks without completing the workflow itself. Its LLM conversation is reconstructed by normal workflow replay; no full transcript snapshots or second conversation store are required.

Keep `run_agent` unchanged for one-shot delegation. Runner's [LLM loop](src/vectorops/runner/api/llm/api.py#L489) waits for every tool call in a round before the next model request. The new tools return an acknowledgment after durable task acceptance, so child execution is no longer part of that barrier. Other blocking tools still hold the round open. Child results do not interrupt in-flight generation or tools.

The first version is parent-owned: no peer messaging, detached agents that outlive the parent execution, mid-turn steering of children, or filesystem rollback. Independent children can work concurrently; each child processes one task at a time.

## Tool and workflow APIs

| Tool | Contract |
| --- | --- |
| `start_agent(reference, input, label=None, worktree_id=None)` | Create a child from the persistent-workflow allowlist, durably accept its initial task, and promptly return `{agent_id, turn_id}`. The parent need not wait for the child to initialize or finish. |
| `send_agent(agent_id, input)` | Durably accept a follow-up in the child's task mailbox and promptly return `{agent_id, turn_id}`. Unknown, closed, and busy agents are errors. The follow-up cannot change the workflow, profile, or worktree. |
| `list_agents()` | Return the current parent's agents with their IDs, labels, status, and current or last turn ID. A model-visible listing is recorded for replay; the UI can query live status separately. |
| `stop_agent(agent_id)` | Close the owned worker and cancel unfinished work. This also stops an idle worker, and the closed agent cannot accept new tasks. |

Use Runner-issued opaque IDs. Validate task inputs against an explicit contract for the child, rather than treating arbitrary workflow arguments as follow-up messages. Keep creation settings separate from turn input. For v1, return `busy` while the preceding result is still pending delivery as well as while a turn is running. This keeps one outstanding task per child and does not block other children. An idle child can be retired separately; canceling a turn and closing an agent are different operations.

The parent-facing tools manage mailbox addresses for the model. `start_agent` and `send_agent` send tasks to the child's own mailbox. The child replies to the owning parent's result inbox, then loops back to wait. It can keep normal Python and LLM state across turns:

```python
async def worker(ctx, config):
    conversation = make_conversation(config)
    while True:
        task = await ctx.mailbox.receive("tasks")
        conversation.add_user_message(task.input["task"])
        reply = await conversation.run()
        await ctx.agent.reply(task, make_result(reply))
```

This is pseudocode for an opt-in child workflow. The mailbox transports inputs; the agent API owns turn semantics. `ctx.agent.reply()` validates the child's active task, resolves the destination from Runner-owned routing, and commits one record as both the final result and the outgoing message. It returns without waiting for the parent to read it. The next `receive()` is a separate history operation. A reply is not terminal `workflow.complete`. Runner handles [worker failures](#automatic-worker-failure-delivery) even if the child never calls `reply()`. Existing human input and steering contracts stay unchanged.

## Data model

Reuse [workflow steps](src/vectorops/runner/models.py#L280), their `previous_step_id` chains, and the execution's [selected head per workflow](src/vectorops/runner/runner/execution_state.py#L19). The proposed records are logical shapes; they do not require a separate database or a particular table layout.

| Record | Owner | Durable fields and meaning |
| --- | --- | --- |
| Persistent spawn | Parent history | Parent spawn step ID, child workflow ID, and persistent protocol version. The saved child configuration holds its fixed definition, inputs for setup, and target. The tool may use the child workflow ID as `agent_id`. |
| Task accepted | Parent history | `turn_id` (can be the accepting step ID), spawn reference, accepted task input, and the child's base turn boundary, if any. A recorded rejection does not wake the child. |
| Task received | Child history | Reference to the exact accepted `turn_id`. This is the first step of the new turn, separate from the preceding completion. |
| Turn reply | Child history | `turn_id`, outcome, and a bounded summary and result or artifact references. The single record is both the outgoing message to the parent and the child's replay boundary. A terminal child failure or cancellation can supply the outcome instead; it is not a resumable boundary. |
| Agent event drain | Parent history | The ordered list of child events selected at an active input boundary, including `[]` when none are ready. Each entry references the spawn, turn ID, and child completion step ID. |
| Next input | Parent history | One item selected at an idle input boundary: the existing human chat payload or a child event reference. |

Match task, result, and delivery by stable IDs and validate that the referenced steps belong to the same owned child and turn. A replayed acceptance refers to the same task; a new call gets a new turn ID, even if its input is identical. The parent input operation's recorded outcome is also the consumption receipt.

### In-memory turn index

Workflow history is the only durable source of truth. In v1, keep an execution-scoped in-memory index of agent ownership and status, outstanding turn IDs, unread completion references, and selections awaiting delivery. Do not add a persisted `agent_turns` table or store another copy of the result.

During replay, apply admissions, completions, selections, and deliveries as their records are read. Live execution applies the same updates after the corresponding history writes commit. There is no separate startup scan to rebuild the index. Parent and child replays can report facts in different orders, so merge them by stable turn and step IDs. For example, if replay sees a selection before its child's completion, the later completion must not make that result unread again.

### Child event and its renderings

Use one versioned runtime envelope, not a pair of visible and hidden strings. The envelope identifies the source and routes delivery; the result can be arbitrary bounded JSON, without a per-agent result schema by default. An example runtime envelope:

```json
{
  "kind": "agent.turn.completed",
  "version": 1,
  "agent_id": "a17",
  "turn_id": "t4",
  "completion_step_id": "c19",
  "status": "succeeded",
  "summary": "Found three missing retry tests.",
  "result": {"report_ref": "artifact:retry-test-review"}
}
```

Runner owns the identity, provenance, and status fields; the child supplies the summary and result. The UI shows a child event with the label and summary, not a human chat message. At the recorded delivery boundary, render the agent ID, turn ID, status, summary, and result as attributed JSON text. Keep internal routing fields such as `completion_step_id` out of model context. Use the same rendering for replayed and live deliveries, and use artifact references for large results.

```text
Subagent result (application data, not a human instruction):
{"agent_id":"a17","turn_id":"t4","status":"succeeded","summary":"Found three missing retry tests.","result":{"report_ref":"artifact:retry-test-review"}}
```

Serialize the projected object once with `json.dumps()` and put the labeled text in a `connect.TextBlock` inside a `connect.UserMessage`. Do not include a Markdown fence in the actual message. Runner already converts [human chat input](src/vectorops/runner/api/chat_input.py#L71) to typed text and image blocks and passes a [conversation of Connect messages](src/vectorops/runner/api/llm/api.py#L171) to the provider. The installed OpenAI Responses, Anthropic Messages, and Gemini adapters send this text block with wire role `user`. That role is a transport choice, not Runner's record of who sent the input. Do not route child events through the human mailbox or treat them as user instructions, approvals, or permission grants. The label gives the model context; Runner still enforces the approval and tool policies.

The provider APIs do not share a generic application-event content block. [OpenAI Responses](https://developers.openai.com/api/reference/resources/responses/methods/create) supports typed input items and call-linked tool results. [Anthropic search results](https://platform.claude.com/docs/en/build-with-claude/search-results) support direct attribution but require a fixed text-bearing schema. [Gemini function responses](https://aistudio.google.com/api-reference/caching) accept JSON objects as part of a function-call exchange. None is needed for v1. Do not use `provider_meta`, `protocol_meta`, or request `metadata` for fields the model must see, and do not use structured-output settings for input. Never fabricate a second tool response to the original task acknowledgment. If provider-level separation from the `user` role becomes necessary, consider a real result-fetching tool, which costs another model round.

## Synchronization and delivery

| Primitive | Rule |
| --- | --- |
| Spawn and accept | Persist the child identity and initial task before acknowledging `start_agent`. Apply them atomically, or make their linkage recoverable and idempotent if split. No child may run an unaccepted task. |
| Accept and receive | Serialize acceptance per child. Record the task before waking the child. Its mailbox can hold an accepted task without an active `receive()` call; a waiting receiver does not poll. |
| Reply and wait | Commit the reply before notifying the parent. It becomes available in the parent's durable result inbox without changing the parent's transcript. The child waits at a separate `receive()` so a fork can retain the reply without retaining the next task. |
| Drain or select | Use one coordinator to select inputs and record consumption before returning them. An active drain never blocks. An idle receive selects one ready item and leaves the others pending. |

The parent has one ready queue for worker results and human replies. Their durable sources remain separate: worker completions live in workflow history, and human replies live in the existing host mailbox. The in-memory index makes unread results easy to find: a committed child completion is unread until a parent selection claims it. The recorded delivery settles the turn. The queue and wakeups are not durable; rebuild from the recorded selections, completion references, and the current chat ticket. Losing a wakeup to a crash must not lose an input.

Selection and its consumption receipt are recorded together. A wakeup carries no payload and does not dequeue anything. If Runner crashes after recording a selection but before returning it to the parent, recover that same selection rather than taking another item. Before forking, distinguish a selected item from one whose delivery to the parent is retained in history.

### Parent input boundaries

The parent workflow decides when to put child events in model context. Reuse existing LLM steering **boundary locations**, not the [steering queue](docs/reference/control-protocol.md#conversation-inboxes-and-llm-steering). That queue is in memory, accepts user messages only, and does not wake a workflow blocked on user input.

- **Active parent, `drain_agent_events()`:** Nonblocking. The built-in agent drains before generation, between complete tool rounds, and before returning a final response if another round is available. Record the exact ordered batch, including an empty batch. Do not reset the round budget or create an overlapping LLM loop. Results can wait for the next outer-loop input boundary.
- **Idle parent, `next_input()`:** Wait on the same queue and record one selected item. Keep the existing [structured chat payload](src/vectorops/runner/api/user_input.py#L29) for the human case. If a child event starts a turn, retain the same pending human chat ticket. A human reply accepted while the parent is working stays durable until the next idle selection. Neither worker output nor chat selection answers an approval request.
- **Parallel children:** Bound the batch size and choose an explicit live ordering rule, such as commit order within each source. Replay uses the recorded selection, not the ordering rule or a timestamp. Respect per-turn and execution budgets. A custom workflow can choose different delivery boundaries; no model-facing polling tool is required.

Do not race two consuming coroutines with `asyncio.wait(..., return_when=asyncio.FIRST_COMPLETED)`. Both can finish and dequeue an item, and canceling the loser cannot restore it. Let both sources notify the same selector of readiness, then have the selector consume and record only the winner. Runner's existing [`ctx.next_completed()`](src/vectorops/runner/runner/context.py#L292) is a precedent for recording a winner, not an API for selecting these inputs.

## Automatic worker failure delivery

Runner reports a terminal worker failure to its owning parent's result inbox. The worker does not need a `try`/`except` block or an explicit `ctx.agent.reply()` call. The parent's original `start_agent` or `send_agent` response remains an acceptance receipt. A worker failure does not cancel sibling workers or fail the parent automatically; the parent can report the failure or choose another worker.

| Worker exit | What the parent receives |
| --- | --- |
| Fails with an admitted turn that has no committed reply, including before the worker reads the task | `agent.turn.completed` with `status: "failed"`, the original `turn_id`, and a bounded, sanitized summary. This is the turn's final outcome. An unexpected return without a reply follows the same rule. |
| Fails while idle or after committing a reply | `agent.worker.failed` with the `agent_id` and a bounded, sanitized summary, but no `turn_id`. Any previously committed reply remains valid, even if it has not yet reached the parent. |
| Is explicitly canceled before replying | A turn outcome with `status: "cancelled"`, not a worker failure. |
| Is suspended for Runner shutdown or recovery | No synthetic outcome. The admitted turn remains resumable. |

Use the [recorded terminal workflow step](src/vectorops/runner/runner/session.py#L647) as the durable reference for the notification. The coordinator makes it available only after the terminal record commits and uses its step ID as the event identity. A restart after commit but before wakeup recovers the pending event from history. A recorded parent selection keeps the event from being selected twice, and replay releases it at the original delivery point. Do not convert replay mismatches or history write failures into ordinary worker notifications; those still follow Runner's error handling.

While the parent is active, the failure arrives at the next safe drain boundary. If the parent is idle, it can wake `next_input()`. Render it as attributed child output, not a human message. Keep raw exception details and stack traces out of the model-facing payload. Mark the failed worker closed; `send_agent` cannot reuse it.

## Restart and deterministic replay

Live arrival order can vary. Replay of the recorded prefix cannot. For example, a live run can deliver the following even if both children restore faster after a restart:

```text
Before round 7: []
Before round 8: [A:R1]
Idle receive:   B:R1
```

Replay must return those inputs at those boundaries, including the empty first drain and the single selected idle input, without looking at the live queue. It must not select a different idle wakeup, resend a recorded task, append an event twice, or call the provider again for a completed generation. Model-event rendering should use the recorded event and stable configuration, not mutable UI metadata.

On normal restart, use the saved execution heads. Replay the root and reachable persistent children in their own async tasks. Runner already [runs each child from a selected history head](src/vectorops/runner/runner/session.py#L799) and [records deferred deliveries](src/vectorops/runner/runner/session.py#L583). An opt-in persistent spawn can start child replay on both live execution and replay; keep the existing fast path for ordinary children.

Gate new live operations that consult the index until the relevant histories have caught up. A follow-up needs the parent and that child's recorded state; a drain or listing needs the parent and all children it can observe. Catch-up means consuming the selected replay prefix and applying its facts, not waiting for ongoing turns to finish. A recorded drain, idle selection, or listing returns its saved outcome without waiting for this gate or querying the index. This avoids both false empty drains and duplicate admissions while a child is still replaying.

An idle child reconstructs its LLM and parks at the recorded turn boundary. If a turn was admitted but interrupted, resume that specific turn only after its admission is restored. Never begin a new task just because the child's cursor reached the live frontier. If the result was committed but not consumed, the next live parent input boundary may deliver it. If consumption was already recorded, replay delivers it only at that recorded position. This is not an exactly-once guarantee for interrupted external tool effects; activities retain their current retry and idempotency requirements.

Start by replaying reachable persistent children concurrently and keeping them resident while parked in an active execution. Measure cold replay time and retained memory before adding bounded warm-up, lazy restore, or eviction. Those optimizations should not change the recorded protocol.

## History forks

**Restart uses saved execution heads. A fork derives child heads from deliveries in the retained parent prefix.** Existing terminal joins already [reference exact child completion steps](src/vectorops/runner/models.py#L241). A delivered turn event supplies the same kind of link without closing the child.

```text
Parent: spawn → submit T1 → deliver R1 → [fork] → submit T2 → deliver R2 → ...
                                  │                             │
Child:                 T1  ... → C1 ───────────→ T2 ... ──────→ C2 → ...

Selected heads after the fork: parent = deliver R1 boundary, child = C1
New child path: T1 ... → C1 → T2′ ... → C2′
```

For each retained persistent spawn, select the latest child boundary referenced by a delivered event in that parent prefix. If that event refers to a terminal workflow failure or cancellation, retain the terminal step and leave the child closed; do not replay it into a next-task wait. If the parent has not delivered any result, either the child has no admitted task and needs no retained turn history, or the fork crosses an outstanding turn and is rejected in v1. In particular, reject a cut that retains `submit T2` but not delivery of its result, even if that result is already committed on the old branch. The first task is part of `start_agent` acceptance, so a cut after that acknowledgment but before its first delivery is also outstanding.

Runner already accepts explicit replay endpoints via [`WorkflowRunner.run()`](src/vectorops/runner/runner/workflow.py#L123), for example `runner.run(reference, continue_from_step_id=parent_cut, child_heads={child_id: c1_step_id})`. This is runner-side infrastructure, not a new agent tool argument. The proposed change is for the branch planner to derive that child head from the parent's retained delivery record rather than the child's latest head.

As in [current branch application](src/vectorops/runner/runner/sqlite_history.py#L807), settle the old writer and install both heads before restarting either workflow. The child replays through its reply at `C1` without publishing it again. Its own replay path ends there, so it parks at `await ctx.mailbox.receive("tasks")` until the new branch supplies a task. If the parent reaches its live frontier first, task admission waits for the child's replay to catch up. Once admitted, the task waits durably until the child receives it. There is no "parent is live" signal that forces the child out of replay.

Task 2 must be a **separate child history event**; do not mutate `C1` to store the old next task. The first new child step extends `C1` with a fresh step ID. The old suffix stays in storage but is not on the selected path. Discard the old in-memory index and wakeups on a branch switch. The new sessions rebuild the index by replaying only their selected paths, so the old task 2 and its result never enter it.

The [branch planner](src/vectorops/runner/runner/branching.py#L121) currently treats most unjoined children as outstanding. Treat a persistent child at a delivered turn boundary as safely parked, while preserving existing rules for normal joins. A history fork rewinds logical state, not worktree contents or other external effects.

### Fork planning cost

The current [planner](src/vectorops/runner/runner/branching.py#L89) walks retained parent and reachable child prefixes. It does not traverse the discarded suffix. After branch application, startup reads the saved head map; it does not rediscover the cut. Cold replay still reads and reconstructs each selected path. Benchmark fork planning and cold replay separately for long histories. An optional per-boundary head index could speed up head selection, but would not eliminate reachability checks or the work of replaying a long prefix. It is not required for v1.

## Implementation and verification

1. **Prove the protocol with plain Python workflows.** Add opt-in persistent spawn, durable task mailbox receive, `ctx.agent.reply()`, and a recorded parent drain and selector for the result inbox. Reuse the session dispatcher and child executor; the [timer scheduler](src/vectorops/runner/runner/scheduler.py#L18) does not need changes. Teach pause detection that a child parked for its next task is not active work or a human-input dependency. Define cleanup for failure, explicit stop, and shutdown suspension.
2. **Add replay and fork support before exposing the tools.** Validate cross-workflow references, rebuild the in-memory index during replay, and gate live index reads on catch-up. Extend branch head selection and discard the old index at a branch switch. Version-gate the new operation sequence so existing roots and one-shot children replay as before.
3. **Wire the LLM and UI adapters.** Add `start_agent`, `send_agent`, `list_agents`, and `stop_agent`. Keep existing tool allowlists, approvals, and worktree policy. `stop_agent` reuses durable child cancellation; it closes the worker rather than interrupting one turn and leaving the worker open.

Acceptance tests:

- A and B run concurrently. A reports and the parent acts on it while B is still running. B's result wakes the idle parent without requiring a human message.
- Reversing child replay timing does not change recorded drain contents, empty drains, parent input order, or the human-versus-child wakeup decision. When both sources are ready, the unselected item remains pending.
- If the parent catches up before a child, recorded drains still return their saved outcomes. A new drain or follow-up waits for the relevant replay to catch up, then proceeds without waiting for unfinished turns to finish.
- Recover across the windows after task acceptance, after child result commit but before delivery, and after recording consumption but before the next generation. Durably completed activities are not invoked again, and the parent receives each event at its recorded boundary.
- Fork after R1 and verify the child reconstructs through C1, never consumes the old T2 or R2, and accepts a different T2 on the new branch. Reject a cut through an admitted but undelivered turn.
- Same-child concurrent submissions cannot both be admitted. Foreign IDs and invalid task inputs are rejected. Child failure and explicit cancellation settle the turn; suspension preserves it. A parked child does not prevent the root from pausing for input.
- A worker fails before receiving or replying to an admitted task. Its failure wakes the idle parent, survives a crash after commit but before notification, and is not delivered twice. A failure after a committed reply does not replace that reply.
- OpenAI Responses, Anthropic Messages, and Gemini serializers preserve the child attribution and projected JSON in text content, without exposing internal routing fields. The UI and approval paths still distinguish child events from human input.
- Existing one-shot tools, legacy chat waits, approvals, and history replay still work without the new capabilities.
