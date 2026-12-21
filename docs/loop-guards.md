# Loop guards

`RuntimeBuilder::loop_guard` installs a read-only policy in the native agent loop.
`SpawnBuilder::loop_guard` selects a session policy.
Routed children inherit their parent's guard unless the host explicitly supplies another.
Claude, Codex, Antigravity and Pi support the same contract.
Unsupported runtime backends reject guarded sessions before building an agent.

```rust
let runtime = nanocode::Nanocode::builder()
    .loop_guard(std::sync::Arc::new(policy))
    .build()?;
```

The application implements `nanocode::loop_guard::LoopGuard`.
The SDK retains each backend's prompts, tool schemas, inference loop and durable execution rules.
Memory selection, organization membership and task approval belong in the application policy.

## Events

| Event | Native boundary | Decision |
| --- | --- | --- |
| `TurnStart` | Before starting a new turn | Inject separate context or reject admission |
| `Resume` | Before resumed execution and each model round | Recheck authorization or reject execution |
| `BeforeTool` | Before native tool dispatch | Permit dispatch or return a denied tool result |
| `TurnStop` | Before successful completion | Finish or append the blocking reason and continue |

Invocations carry session, root session and turn identity.
Tool invocations also carry the call ID, native tool name and serialized input.
Only `TurnStart` may return context. Other context-bearing decisions fail validation.
Context supplements the conversation without replacing the human prompt.
A stop block uses the backend's continuation path, not a second application loop.

## Read-only contract

Checks may repeat after recovery. They must not send messages, execute tools, grant approvals or mutate business state.
They may read current authorized memory and policy, including revocation state.
Native history retains admitted context and stop continuations through existing persistence formats.
No guard-specific persisted format or automatic external-work replay is introduced.

Errors fail closed at their boundary. A rejected tool does not execute.
An unavailable authorization source is not an empty memory result or an implicit permit.
Native cancellation also interrupts pending guard reads.
Existing backend recovery determines whether a failed turn needs reconciliation.

This guard does not replace effectful lifecycle callbacks or their durable receipt protocol.
Claude's existing lifecycle hooks remain available for those integrations.
Hosts must reinstall the appropriate guard when reopening a session.
