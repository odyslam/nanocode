use crate::{
    ClaudeHookFuture, ClaudeLifecycleDecision, ClaudeLifecycleEvent, ClaudeLifecycleInvocation,
    ClaudeLifecycleOutcome, ClaudeToolDecision, ClaudeToolHooks, ClaudeToolInvocation,
};
use nanocode_agent_core::loop_guard::{
    self, GuardDecision, GuardEvent, GuardInvocation, LoopGuard,
};
use std::sync::Arc;

pub(crate) struct GuardHooks(pub(crate) Arc<dyn LoopGuard>);

impl ClaudeToolHooks for GuardHooks {
    fn handles_lifecycle(&self, event: &ClaudeLifecycleEvent) -> bool {
        matches!(
            event,
            ClaudeLifecycleEvent::UserPromptSubmit { .. } | ClaudeLifecycleEvent::Stop { .. }
        )
    }

    fn lifecycle<'a>(
        &'a self,
        invocation: &'a ClaudeLifecycleInvocation,
    ) -> ClaudeHookFuture<'a, Result<ClaudeLifecycleOutcome, String>> {
        Box::pin(async move {
            let event = match &invocation.event {
                ClaudeLifecycleEvent::UserPromptSubmit { .. } => GuardEvent::TurnStart,
                ClaudeLifecycleEvent::Stop {
                    last_assistant_message,
                    ..
                } => GuardEvent::TurnStop {
                    message: last_assistant_message.clone(),
                },
                _ => return Ok(ClaudeLifecycleOutcome::default()),
            };
            let decision = loop_guard::check(
                Some(self.0.as_ref()),
                &GuardInvocation {
                    session_id: invocation.session_id.clone(),
                    root_session_id: invocation.root_session_id.clone(),
                    turn_id: invocation.turn_id.clone(),
                    event,
                },
            )
            .await
            .map_err(|error| error.to_string())?;
            Ok(match decision {
                GuardDecision::Continue { context } => ClaudeLifecycleOutcome {
                    additional_context: context,
                    ..ClaudeLifecycleOutcome::default()
                },
                GuardDecision::Block { reason } => ClaudeLifecycleOutcome {
                    decision: ClaudeLifecycleDecision::Block(reason),
                    ..ClaudeLifecycleOutcome::default()
                },
            })
        })
    }

    fn before<'a>(
        &'a self,
        name: &'a str,
        input: &'a serde_json::Value,
        invocation: &'a ClaudeToolInvocation,
    ) -> ClaudeHookFuture<'a, Result<ClaudeToolDecision, String>> {
        Box::pin(async move {
            let decision = loop_guard::check(
                Some(self.0.as_ref()),
                &GuardInvocation {
                    session_id: invocation.session_id.clone(),
                    root_session_id: invocation.root_session_id.clone(),
                    turn_id: invocation.turn_id.clone(),
                    event: GuardEvent::BeforeTool {
                        call_id: invocation.call_id.clone(),
                        name: name.to_owned(),
                        input: input.to_string(),
                    },
                },
            )
            .await
            .map_err(|error| error.to_string())?;
            Ok(match decision {
                GuardDecision::Continue { .. } => ClaudeToolDecision::Allow,
                GuardDecision::Block { reason } => ClaudeToolDecision::Deny(reason),
            })
        })
    }
}
