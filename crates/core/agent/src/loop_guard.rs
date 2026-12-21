#[path = "loop_guard_sim.rs"]
pub mod sim;
use crate::{NanocodeError, Result};
use serde::{Deserialize, Serialize};
use std::{future::Future, pin::Pin};

#[cfg(not(target_family = "wasm"))]
pub type GuardFuture<'a> = Pin<Box<dyn Future<Output = Result<GuardDecision>> + Send + 'a>>;
#[cfg(target_family = "wasm")]
pub type GuardFuture<'a> = Pin<Box<dyn Future<Output = Result<GuardDecision>> + 'a>>;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
pub enum GuardEvent {
    TurnStart,
    Resume,
    BeforeTool {
        call_id: String,
        name: String,
        input: String,
    },
    TurnStop {
        message: String,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GuardInvocation {
    pub session_id: String,
    pub root_session_id: String,
    pub turn_id: String,
    pub event: GuardEvent,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "decision", rename_all = "snake_case", deny_unknown_fields)]
pub enum GuardDecision {
    Continue { context: Vec<String> },
    Block { reason: String },
}

impl GuardDecision {
    pub const fn allow() -> Self {
        Self::Continue {
            context: Vec::new(),
        }
    }

    pub fn admitted(self) -> Result<Vec<String>> {
        match self {
            Self::Continue { context } => Ok(context),
            Self::Block { reason } => Err(rejected(NanocodeError::InvalidRequest(reason))),
        }
    }
}

pub trait LoopGuard: Send + Sync {
    fn check<'a>(&'a self, invocation: &'a GuardInvocation) -> GuardFuture<'a>;
}

pub async fn check(
    guard: Option<&dyn LoopGuard>,
    invocation: &GuardInvocation,
) -> Result<GuardDecision> {
    let Some(guard) = guard else {
        return Ok(GuardDecision::allow());
    };
    if sim::mutated(sim::Mutation::SkipsResume) && matches!(invocation.event, GuardEvent::Resume) {
        return Ok(GuardDecision::allow());
    }
    let result = guard.check(invocation).await;
    if sim::mutated(sim::Mutation::FailsOpen) && result.is_err() {
        return Ok(GuardDecision::allow());
    }
    let decision = result.map_err(rejected)?;
    if sim::mutated(sim::Mutation::DropsContext)
        && matches!(decision, GuardDecision::Continue { .. })
    {
        return Ok(GuardDecision::allow());
    }
    if !matches!(invocation.event, GuardEvent::TurnStart)
        && matches!(&decision, GuardDecision::Continue { context } if !context.is_empty())
    {
        return Err(rejected(NanocodeError::InvalidRequest(
            "only turn-start guards can inject context".into(),
        )));
    }
    Ok(decision)
}

#[derive(Debug)]
struct Rejected(NanocodeError);

impl std::fmt::Display for Rejected {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "loop guard rejected execution: {}", self.0)
    }
}

impl std::error::Error for Rejected {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

impl crate::BackendFailure for Rejected {
    fn rejected(&self) -> bool {
        true
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

fn rejected(error: NanocodeError) -> NanocodeError {
    match error {
        NanocodeError::TurnCancelled | NanocodeError::TurnStopped => error,
        error => NanocodeError::Response(crate::BackendError(Box::new(Rejected(error)))),
    }
}
