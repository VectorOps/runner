# Tool approval

Control which model-selected tools can run automatically and which require a human
response. Approval does not sandbox the tool or guarantee that its effects can be undone.

## Configure automatic approval

In user or project `config.toml`:

```toml
[components.tools.approval]
approve_all = false
```

`approve_all` defaults to `false`. When LLM tool safety is disabled,
`approve_all = true` permits otherwise valid tool calls without confirmation unless
a denial or mandatory human checkpoint applies. This also affects tools added later.
Review the scope of individual grants: `read_file` can read outside the target.

Argument validation and mandatory registered checks still apply. Without a grant,
the default approval channel is `tool.approval`. A connected host or CLI client must
answer the request; a foreground workflow does not provide an approval interface.

## Auto-review calls without a scoped decision

To let a separate reviewer assess calls that do not have a matching explicit
decision, configure a [model and credentials](authentication.md), then set:

```toml
[components.tools.safety]
enabled = true
mode = "rule_first"
```

Runner validates the call and applies mandatory checks and matching deny rules
first. A matching allow rule with the exact `review_scope` property skips model
review. `approve_all` and grants without `review_scope` do not skip review or
approve a call in this mode. Tools marked `require_human=True` always require a
human unless denied; Runner does not spend a model request on them.

By default, a usable low-risk allow can automatically execute an eligible
restricted project read or listing. To review tools without an effect summary
and delegate approval for specific activity tools, configure the following.
Replace `inspect` with the exact registered name of a tool you trust the reviewer
to approve:

```toml
[components.tools.safety]
enabled = true
mode = "rule_first"
send_tool_arguments = true
include_tool_schema = true
delegate_tools = ["read_file", "list_files", "inspect"]
```

`send_tool_arguments` opts in to disclosing the tool name, description, and
arguments to the configured provider. `include_tool_schema` is optional and adds
the input schema to that request. Leave `delegate_tools` unset to retain the
restricted-read defaults, or set an exact list to choose which tools can use a
model allow. An empty list means review without model approval. Listing an
activity tool delegates a one-call decision under its existing permissions; it
does not sandbox the tool. In particular, local commands run with the runner
account's permissions. Workflow tools can receive generic review, but generic
delegation does not replace their human checkpoint.

When automatic approval does not apply, Runner requires human confirmation.
The request's optional `safety_review` field
distinguishes `escalated` (with a risk and reason code), `not_assessed`,
`unavailable` (such as a timeout or invalid response), and `human_required`.
Reviewer output never changes a rule or overrides a policy denial.

To reuse a human decision for the same action, inspect the request's
`auth_context.properties.review_scope`. When answering with `scope` set to
`workflow` or `workspace`, include that exact value in `properties`. A one-call
answer creates no rule. The same scoped property can be used with the rules API,
which is a trusted controller interface. Runner derives the fingerprint from the
arguments, tool definition and version, target root, and authorization context.
It does not pin mutable file content, DNS, or redirect destinations. Do not use
this mechanism as an execution sandbox.

File reads and `web_fetch` still use their typed effect summaries even when
argument disclosure is enabled. `web_fetch` stays human-gated because its
summary omits request details. A tool can supply a `review_evidence` formatter
returning `tool_safety.FormattedArguments` to customize the generic arguments.
`incomplete` defaults to `true`; an incomplete summary can inform the human
but cannot authorize execution. The `exec` formatter preserves the proposed
command and omits environment overrides and stdin; nonempty omitted inputs
make the review incomplete. Without argument disclosure, calls without a typed
effect summary go to a human without a model call.

Runner withholds recognizable sensitive or oversized generic payloads rather
than truncating them. This is not a complete secret detector. Enable argument
disclosure only for a provider trusted with the data that tools can receive.
The reviewer gets no tools, prior tool results, or conversation history. A
custom `prompt` adds local policy to the fixed risk rubric and strict JSON
verdict protocol.

Runner reuses recorded review decisions on recovery. When rerunning an
interrupted model-authorized call or resolving a scoped human request, Runner
checks the call binding and live deny rules again. Revoking generic delegation
also stops an interrupted model-approved call. Completed tool calls replay
without another review or execution.

## Enforce LLM tool safety

Optionally enable model review to block risky calls and approve only calls whose
effects Runner knows how to restrict. This is disabled by default.
Configure a model and its [credentials](authentication.md) before enabling it:

```toml
[components.llm.profiles.weak]
model = "openai/gpt-4.1-mini"

[components.tools.safety]
enabled = true
profile = "weak"
timeout_seconds = 5
```

The model name is illustrative; choose one available through your provider.
This section describes `mode = "enforce"`, the default when `mode` is omitted.
When enabled, mandatory checks and matching deny rules take precedence. Neither
`approve_all` nor a saved grant can bypass review or human confirmation. A binding
with `ToolApproval(require_human=True)` always goes directly to the host unless
denied. Existing pending confirmations keep their original decision path.

| Review result | What happens |
| --- | --- |
| Exact approval token on an eligible call | Runner executes with the approved restrictions |
| Exact token on a human-only call, or `ASK` | Runner requests human confirmation |
| `UNSAFE` | Runner blocks the attempt without opening a confirmation request |
| Invalid response, provider error, or timeout | Runner blocks the attempt without opening a confirmation request |
| Sensitive or oversized input | Runner withholds it from the reviewer and requests human confirmation |

If an existing custom prompt used `UNSAFE` to request human approval, change it
to return `ASK` for that case. `UNSAFE` now blocks new calls.

The built-in `read_file` and `list_files` tools are eligible only for simple
project-relative paths. Automatic reads and listings do not follow symlinks;
hidden paths and recognizable credential names are not eligible and are omitted
from automatic listings. External reads, including external dependencies, still
need a human. Model review alone never authorizes local commands, edits, network
calls, delegation, or MCP tools. A trusted tool author can declare
`safety_capability="bounded"` only if the implementation independently enforces
its narrowly scoped effects.

| Setting | Default | Meaning |
| --- | --- | --- |
| `enabled` | `false` | Enforce LLM safety review for fresh tool calls |
| `mode` | `"enforce"` | `"enforce"` reviews even calls with matching grants; `"rule_first"` respects exact scoped decisions and escalates non-approvals |
| `profile` | `"weak"` | Existing LLM profile used by the runner helper |
| `timeout_seconds` | `5` | Positive finite total assessment deadline, including authentication |
| `max_output_tokens` | `256` | Positive output-token limit for the assessment, overriding the LLM profile limit |
| `prompt` | Built-in conservative policy | Replacement safety instructions |
| `record_reply` | `false` | Save bounded reviewer reply text in tool step history for debugging |

The reviewer inherits the selected profile's reasoning settings. Reasoning can
use part of the output budget on providers that count it toward the limit. If
assessments commonly hit the token limit or deadline, consider a faster reviewer
model or adjust the corresponding safety setting. Neither setting changes the
approval policy.

The built-in prompt looks for credential access, sensitive disclosure, security
weakening, destructive or global effects, and out-of-scope actions. It does not
infer user permission from the proposed call. Replacing the instructions does not
change the runtime restrictions. For example:

```toml
[components.tools.safety]
enabled = true
prompt = """
Approve only bounded, non-sensitive reads of project documentation.
Block credential access, external disclosure, and destructive actions.
Ask a human when intent or effects are unclear.
"""
```

The runner appends a fixed response protocol after your prompt. Each request gets
a fresh cryptographically random approval token. The model must return exactly
that token in a single final text block, with optional surrounding whitespace.
The runner ignores separately typed reasoning blocks. Quoted tokens, explanations,
tool calls, other content, and incomplete responses are invalid verdicts. Without
a connected approval interface, calls requiring a human cannot execute. Invalid
safety configuration cannot permit execution. Cancellation propagates.

Assessment sends the tool name, version, description, arguments, and a runtime
capability classification to the selected provider. It does not send the target
root, conversation history, tool results, or credentials
resolved by the tool. Before sending, the runner abstains on recognizable sensitive
fields such as authorization headers, passwords, tokens, request bodies, content,
environment values, credential assignments, and URLs containing user information,
query strings, or fragments. Inputs larger than 16 KiB also require confirmation
without being sent or truncated. These checks are conservative heuristics, not a
complete secret detector. Do not enable this feature where call data must not be
disclosed to that provider.

Random tokens prevent accidental approval matches, not prompt injection or model
misclassification. Model approval is not proof of safety and does not sandbox tool
effects. Use deterministic restrictions for hard security boundaries.

Completed assessments are persisted on the tool step before authorization. History
stores the approval result, profile, configuration and input hashes, and bounded
failure and diagnostic codes. `explicit_unsafe` indicates a model block and
`confirmation_required` indicates that the model requested a human.
`wrong_token` or `invalid_text` indicates a response that did not follow the protocol,
and `length_limited` or `timeout` indicates a budget issue. A `model_error` without a
diagnostic can come from configuration, authentication, or the provider. Older
assessments may not have a diagnostic. An approval is call-scoped and never
creates a workflow or workspace grant. Recovery reuses the
recorded assessment, including after the feature is disabled or its prompt changes;
completed replay makes no assessment request. An interrupted request whose result
was not persisted can run again and incur another provider charge. Settings changes
affect fresh assessments, not recorded decisions. New records bind the review to
the call and target; an interrupted model-approved call must still match when it
resumes. Older workflows with binding-local approval can use a recorded human
approval, but cannot start an unapproved tool while safety is enabled.

## Inspect reviewer replies

To diagnose invalid verdicts, add `record_reply = true` to the existing
`[components.tools.safety]` section in the project config. With review enabled,
fresh tool steps in either mode expose `safety_assessment.reviewer_reply` in
history and step events. `text_blocks` preserves the returned text blocks,
including their spacing and order. `truncated` marks a preview cut at 16 blocks
or 4,096 characters. The runner validates the full reply as before.

This setting is off by default. Replies are untrusted and may echo tool data or
include the one-time token, so enable it only in workspaces where that text can
be retained and shared with history readers. The recording does not include the
request, reasoning blocks, tool-call payloads, or exception text. If no response
reached the runner, there is no reply to record. Disabling capture stops new
recordings; it does not remove existing replies or recover previously discarded
ones.

## Answer a request

Inspect pending input before replying:

```bash
uv run vops-runner client --port 8765 input list EXECUTION_ID
uv run vops-runner client --port 8765 input show EXECUTION_ID REQUEST_ID
uv run vops-runner client --port 8765 input send EXECUTION_ID REQUEST_ID --value '{"approved":true}'
```

| Response | Meaning |
| --- | --- |
| `{"approved":true}` | Approve this call |
| `{"approved":false,"reason":"Not needed"}` | Reject this call |
| `{"approved":true,"scope":"workflow"}` | Approve this call and future calls to the same tool in this workflow instance |

Workflow grants without selected properties cover every argument for the exact tool name. They do not apply
to children, siblings, or other root executions. They survive resume and branch
continuations, have no revocation API, and do not answer already-pending requests.
Mandatory checks still run. See the [protocol reference](../reference/control-protocol.md#workflow-scoped-tool-approval)
for response validation and durable receipt rules.

## Recovery and tool errors

Completed outcomes, including rejections, replay without executing the tool again.
Pending requests and accepted answers survive recovery. Enabling automatic approval
does not bypass an outstanding confirmation or rejection. An interrupted approved
tool can run again; side effects need their own idempotency or reconciliation.

By default, validation and implementation exceptions become tool responses with
`is_error=True` and the exception text. The model can recover or choose another
action. Tool implementations are not automatically retried.

To propagate tool exceptions instead:

```python
from vectorops.runner.api import llm


async def main(ctx):
    conversation = llm.LLM("assistant", raise_tool_errors=True)
    conversation.add_user_message("Complete the task or report a failure.")
    return (await conversation.run()).model_dump(mode="json")
```

Use `set_raise_tool_errors(...)` between calls to change this mode.
`invoke_tool(..., raise_errors=True)` offers the equivalent standalone behavior.
Explicit `ToolResponse(is_error=True)` remains a response in either mode. Parallel
calls settle before an exception propagates; no partial round is appended.

Cancellation, authentication failures, replay mismatches, storage failures, and
approval infrastructure failures remain runner errors. Exception text sent to the
model is also stored in history. Tool authors must not put secrets in errors.
Changing strict mode for an existing recorded invocation can break replay.

## Extend approval policy

Trusted Python integrations can use `RunnerProject.tool_policy` to register
`allow(name)`, `remove(name)`, `register_check(name, callback)`, and
`register_matcher(name, callback)` policies. Async checks return a denial reason
or `None`; async matchers return a boolean. Each receives a detached `ToolCall`
with arguments and execution identities. Checks precede grants; exceptions deny access.

Configure extensions before calls begin. Runtime registry grants are not persisted
or shared between separately opened projects. Workspace configuration applies to
all executions in that workspace. Neither policy restricts arbitrary trusted Python.

## Related

- [Security boundaries](../../SECURITY.md)
- [Tool collections](tool-collections.md)
- [Saved-execution compatibility](../reference/compatibility.md)
