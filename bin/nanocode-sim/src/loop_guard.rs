use nanocode_agent_core::{
    NanocodeError,
    loop_guard::{
        self, GuardDecision, GuardEvent, GuardFuture, GuardInvocation, LoopGuard,
        sim::{self, Mutation},
    },
};
use serde_json::{Value, json};
use std::{
    future::Future,
    task::{Context, Poll, Waker},
};

struct Policy {
    session: String,
    unavailable: bool,
    revoked: bool,
}

impl LoopGuard for Policy {
    fn check<'a>(&'a self, invocation: &'a GuardInvocation) -> GuardFuture<'a> {
        Box::pin(async move {
            if self.unavailable {
                return Err(NanocodeError::InvalidRequest("policy unavailable".into()));
            }
            if self.revoked
                || invocation.session_id != self.session
                || invocation.root_session_id != self.session
            {
                return Ok(GuardDecision::Block {
                    reason: "not authorized".into(),
                });
            }
            Ok(match invocation.event {
                GuardEvent::TurnStart => GuardDecision::Continue {
                    context: vec!["fresh scoped memory".into()],
                },
                GuardEvent::TurnStop { .. } => GuardDecision::Block {
                    reason: "persist reviewable outcome".into(),
                },
                _ => GuardDecision::allow(),
            })
        })
    }
}

pub async fn verify(seed: u64, mutation: Mutation) -> Result<Value, String> {
    sim::mutate(mutation);
    let result = cases(seed).await;
    sim::mutate(Mutation::None);
    result
}

async fn cases(seed: u64) -> Result<Value, String> {
    let session = format!("session-{seed}");
    let mut policy = Policy {
        session: session.clone(),
        unavailable: false,
        revoked: false,
    };
    let mut invocation = GuardInvocation {
        session_id: session.clone(),
        root_session_id: session,
        turn_id: format!("turn-{seed}"),
        event: GuardEvent::TurnStart,
    };
    let context = loop_guard::check(Some(&policy), &invocation)
        .await
        .map_err(|error| error.to_string())?
        .admitted()
        .map_err(|error| error.to_string())?;
    if context != ["fresh scoped memory"] {
        return Err("turn context was not injected".into());
    }
    invocation.event = GuardEvent::TurnStop {
        message: "done".into(),
    };
    if loop_guard::check(Some(&policy), &invocation)
        .await
        .map_err(|error| error.to_string())?
        .admitted()
        .is_ok()
    {
        return Err("stop guard did not block".into());
    }
    policy.unavailable = true;
    match loop_guard::check(Some(&policy), &invocation).await {
        Err(error) if error.rejected() => {}
        _ => return Err("guard failure opened admission or became retryable".into()),
    }
    policy.unavailable = false;
    policy.revoked = true;
    invocation.event = GuardEvent::Resume;
    if loop_guard::check(Some(&policy), &invocation)
        .await
        .map_err(|error| error.to_string())?
        .admitted()
        .is_ok()
    {
        return Err("revoked resume was admitted".into());
    }
    policy.revoked = false;
    invocation.root_session_id = "foreign-root".into();
    invocation.event = GuardEvent::BeforeTool {
        call_id: "call".into(),
        name: "effect".into(),
        input: "{}".into(),
    };
    if loop_guard::check(Some(&policy), &invocation)
        .await
        .map_err(|error| error.to_string())?
        .admitted()
        .is_ok()
    {
        return Err("foreign root admitted a tool".into());
    }
    Ok(
        json!({"context":context,"blocked_stop":true,"unavailable_denied":true,"revoked_resume_denied":true,"foreign_root_denied":true}),
    )
}

pub fn check(seed: u64, mutation: Mutation) -> Result<(), String> {
    match std::pin::pin!(verify(seed, mutation))
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(result) => result.map(|_| ()),
        Poll::Pending => {
            sim::mutate(Mutation::None);
            Err("guard fixture unexpectedly suspended".into())
        }
    }
}
