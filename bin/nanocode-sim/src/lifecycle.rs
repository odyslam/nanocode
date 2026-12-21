use std::{
    collections::BTreeMap,
    future::{Future, pending},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll, Waker},
};

use nanocode::claude::{
    ClaudeHookFuture, ClaudeLifecycleDecision, ClaudeLifecycleEvent, ClaudeLifecycleInvocation,
    ClaudeLifecycleOutcome, ClaudeToolDecision, ClaudeToolHooks, ClaudeToolInvocation,
    execution::{Admission, ClaudeExecutionPolicy, PolicyFuture, Step},
    sim::{self, Mutation, run_lifecycle_hooks},
};
use nanocode_agent_core::NanocodeError;
use nanocode_sync::Atom;
use serde_json::{Value, json};

enum Reply {
    Error,
    Pending,
    Outcome(ClaudeLifecycleOutcome),
}

struct Hook {
    calls: AtomicU64,
    reply: Reply,
}

impl Hook {
    fn new(reply: Reply) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicU64::new(0),
            reply,
        })
    }
}

impl ClaudeToolHooks for Hook {
    fn handles_lifecycle(&self, _: &ClaudeLifecycleEvent) -> bool {
        true
    }

    fn lifecycle<'a>(
        &'a self,
        _: &'a ClaudeLifecycleInvocation,
    ) -> ClaudeHookFuture<'a, Result<ClaudeLifecycleOutcome, String>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            match &self.reply {
                Reply::Error => Err("hook unavailable".into()),
                Reply::Pending => pending().await,
                Reply::Outcome(outcome) => Ok(outcome.clone()),
            }
        })
    }

    fn before<'a>(
        &'a self,
        _: &'a str,
        _: &'a Value,
        _: &'a ClaudeToolInvocation,
    ) -> ClaudeHookFuture<'a, Result<ClaudeToolDecision, String>> {
        Box::pin(async { Err("unexpected tool hook".into()) })
    }
}

#[derive(Default)]
struct Receipts {
    rows: Atom<BTreeMap<String, Value>>,
}

fn unexpected<T>() -> PolicyFuture<'static, T> {
    Box::pin(async {
        Err(NanocodeError::InvalidExecutionPolicy(
            "unexpected policy call".into(),
        ))
    })
}

impl ClaudeExecutionPolicy for Receipts {
    fn state_id(&self) -> &'static str {
        "session"
    }
    fn admit(&self, _: String, _: Value, _: bool) -> PolicyFuture<'_, (String, Admission)> {
        unexpected()
    }
    fn begin_attempt(&self, _: String) -> PolicyFuture<'_, ()> {
        unexpected()
    }
    fn continuation(&self, _: String) -> PolicyFuture<'_, Option<Value>> {
        unexpected()
    }
    fn advance(&self, _: String, _: Value) -> PolicyFuture<'_, ()> {
        unexpected()
    }
    fn complete(&self, _: String, _: Value, _: Value) -> PolicyFuture<'_, ()> {
        unexpected()
    }
    fn fail(&self, _: String, _: Value, _: String) -> PolicyFuture<'_, ()> {
        unexpected()
    }
    fn cancel(&self, _: String, _: Value) -> PolicyFuture<'_, ()> {
        unexpected()
    }
    fn release(&self, _: String) -> PolicyFuture<'_, ()> {
        unexpected()
    }
    fn shutdown(&self) -> PolicyFuture<'_, ()> {
        unexpected()
    }
    fn checkpoint(&self, _: Value) -> PolicyFuture<'_, ()> {
        unexpected()
    }

    fn begin_step(&self, _: String, step: String, _: String, _: Value) -> PolicyFuture<'_, Step> {
        Box::pin(async move {
            Ok(self
                .rows
                .read(|rows| rows.get(&step).cloned())
                .map_or(Step::Execute, Step::Replay))
        })
    }

    fn complete_step(&self, _: String, step: String, value: Value) -> PolicyFuture<'_, ()> {
        Box::pin(async move {
            self.rows
                .update(|rows| rows.insert(step.clone(), value.clone()));
            Ok(())
        })
    }
}

fn events() -> Vec<(ClaudeLifecycleEvent, bool)> {
    vec![
        (
            ClaudeLifecycleEvent::SessionStart {
                source: "startup".into(),
            },
            false,
        ),
        (
            ClaudeLifecycleEvent::UserPromptSubmit {
                prompt: "continue".into(),
            },
            true,
        ),
        (
            ClaudeLifecycleEvent::Stop {
                stop_hook_active: false,
                last_assistant_message: "done".into(),
            },
            true,
        ),
        (
            ClaudeLifecycleEvent::PreCompact {
                trigger: "manual".into(),
                custom_instructions: String::new(),
            },
            true,
        ),
        (
            ClaudeLifecycleEvent::PostCompact {
                trigger: "manual".into(),
                compact_summary: "summary".into(),
            },
            false,
        ),
        (
            ClaudeLifecycleEvent::StopFailure {
                error: "provider".into(),
                error_details: "unavailable".into(),
            },
            false,
        ),
        (
            ClaudeLifecycleEvent::SubagentStart {
                agent_id: "child".into(),
                agent_type: "research".into(),
            },
            false,
        ),
        (
            ClaudeLifecycleEvent::SubagentStop {
                agent_id: "child".into(),
                agent_type: "research".into(),
                stop_hook_active: false,
                last_assistant_message: "done".into(),
            },
            true,
        ),
        (
            ClaudeLifecycleEvent::SessionEnd {
                reason: "closed".into(),
            },
            false,
        ),
    ]
}

fn invocation(seed: u64, event: ClaudeLifecycleEvent) -> ClaudeLifecycleInvocation {
    ClaudeLifecycleInvocation {
        session_id: "session".into(),
        root_session_id: "session".into(),
        turn_id: format!("turn-{seed}"),
        event_id: format!("{seed}-{}", event.name()),
        model: "scripted".into(),
        instruction_revision: Some(seed),
        event,
    }
}

fn checked(
    outcome: &ClaudeLifecycleOutcome,
    blockable: bool,
    message: &str,
) -> Result<Value, String> {
    match (&outcome.decision, blockable) {
        (ClaudeLifecycleDecision::Block(reason), true) if reason.contains(message) => {}
        (ClaudeLifecycleDecision::Continue, false)
            if outcome
                .diagnostics
                .iter()
                .any(|line| line.contains(message)) => {}
        _ => {
            return Err(format!(
                "lifecycle failure escaped its boundary: {outcome:?}"
            ));
        }
    }
    serde_json::to_value(outcome).map_err(|error| error.to_string())
}

async fn failed(invocation: &ClaudeLifecycleInvocation, blockable: bool) -> Result<Value, String> {
    let hook = Hook::new(Reply::Error);
    let hooks: Vec<Arc<dyn ClaudeToolHooks>> = vec![hook.clone()];
    let receipts = Receipts::default();
    let first = run_lifecycle_hooks(&hooks, invocation, Some(&receipts))
        .await
        .map_err(|error| error.to_string())?;
    let first = checked(&first, blockable, "hook unavailable")?;
    let replay = run_lifecycle_hooks(&hooks, invocation, Some(&receipts))
        .await
        .map_err(|error| error.to_string())?;
    if first != checked(&replay, blockable, "hook unavailable")?
        || hook.calls.load(Ordering::SeqCst) != 1
    {
        return Err("completed lifecycle receipt did not replay exactly once".into());
    }
    Ok(first)
}

async fn interrupted(
    invocation: &ClaudeLifecycleInvocation,
    blockable: bool,
) -> Result<Value, String> {
    let pending = Hook::new(Reply::Pending);
    let hooks: Vec<Arc<dyn ClaudeToolHooks>> = vec![pending.clone()];
    let receipts = Receipts::default();
    let mut attempt = Box::pin(run_lifecycle_hooks(&hooks, invocation, Some(&receipts)));
    if !matches!(
        attempt
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop())),
        Poll::Pending
    ) {
        return Err("interrupted lifecycle did not suspend".into());
    }
    drop(attempt);
    if pending.calls.load(Ordering::SeqCst) != 1 || receipts.rows.read(BTreeMap::len) != 1 {
        return Err("lifecycle did not persist intent before dispatch".into());
    }
    let resumed = Hook::new(Reply::Error);
    let hooks: Vec<Arc<dyn ClaudeToolHooks>> = vec![resumed.clone()];
    let outcome = run_lifecycle_hooks(&hooks, invocation, Some(&receipts))
        .await
        .map_err(|error| error.to_string())?;
    if resumed.calls.load(Ordering::SeqCst) != 0 {
        return Err("interrupted lifecycle hook was repeated".into());
    }
    let outcome = checked(&outcome, blockable, "outcome unknown after interruption")?;
    let replay = run_lifecycle_hooks(&hooks, invocation, Some(&receipts))
        .await
        .map_err(|error| error.to_string())?;
    if outcome != checked(&replay, blockable, "outcome unknown after interruption")?
        || resumed.calls.load(Ordering::SeqCst) != 0
    {
        return Err("interrupted lifecycle receipt did not replay".into());
    }
    Ok(outcome)
}

async fn context(invocation: &ClaudeLifecycleInvocation, blockable: bool) -> Result<Value, String> {
    let first = Hook::new(Reply::Outcome(ClaudeLifecycleOutcome {
        additional_context: vec!["organization context".into()],
        ..Default::default()
    }));
    let boundary = Hook::new(Reply::Outcome(ClaudeLifecycleOutcome {
        decision: ClaudeLifecycleDecision::Block("approval required".into()),
        additional_context: vec!["task context".into()],
        diagnostics: Vec::new(),
    }));
    let last = Hook::new(Reply::Outcome(ClaudeLifecycleOutcome {
        additional_context: vec!["later context".into()],
        ..Default::default()
    }));
    let hooks: Vec<Arc<dyn ClaudeToolHooks>> = vec![first.clone(), boundary.clone(), last.clone()];
    let outcome = run_lifecycle_hooks(&hooks, invocation, None)
        .await
        .map_err(|error| error.to_string())?;
    let expected = if blockable {
        vec!["organization context", "task context"]
    } else {
        vec!["organization context", "task context", "later context"]
    };
    if outcome.additional_context != expected
        || last.calls.load(Ordering::SeqCst) != u64::from(!blockable)
    {
        return Err("lifecycle context ordering or blocking boundary changed".into());
    }
    if blockable && !matches!(outcome.decision, ClaudeLifecycleDecision::Block(_)) {
        return Err("approval boundary was ignored".into());
    }
    if !blockable
        && (!matches!(outcome.decision, ClaudeLifecycleDecision::Continue)
            || outcome.diagnostics.len() != 1)
    {
        return Err("observational lifecycle blocked execution".into());
    }
    serde_json::to_value(outcome).map_err(|error| error.to_string())
}

pub async fn verify(seed: u64, mutation: Mutation) -> Result<Value, String> {
    sim::mutate(mutation);
    let result = cases(seed).await;
    sim::mutate(Mutation::None);
    result
}

async fn cases(seed: u64) -> Result<Value, String> {
    let mut results = Vec::new();
    for (event, blockable) in events() {
        let invocation = invocation(seed, event);
        results.push(json!({
            "event": invocation.event.name(),
            "error": failed(&invocation, blockable).await?,
            "interrupted": interrupted(&invocation, blockable).await?,
            "context": context(&invocation, blockable).await?,
        }));
    }
    Ok(Value::Array(results))
}

pub fn check(seed: u64, mutation: Mutation) -> Result<(), String> {
    let mut future = std::pin::pin!(verify(seed, mutation));
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(result) => result.map(|_| ()),
        Poll::Pending => {
            sim::mutate(Mutation::None);
            Err("lifecycle simulation left unresolved work".into())
        }
    }
}
