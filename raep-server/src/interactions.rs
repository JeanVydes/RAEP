//! Mirror only the pending public response contract; the runtime remains
//! authoritative for interaction lifecycle and effects.

use raep_types::{
    Event, ExecutionId, InteractionEvent, InteractionId, InteractionOpened, InteractionResponse,
    ProtocolError, StandardErrorCode,
};
use std::collections::BTreeMap;

use crate::{effects::protocol_error, session::Session, ServerError};

#[derive(Clone)]
pub(crate) enum Challenge {
    Open {
        execution: ExecutionId,
        opened: InteractionOpened,
    },
    Answering {
        execution: ExecutionId,
        opened: InteractionOpened,
    },
}

impl Challenge {
    fn execution(&self) -> &ExecutionId {
        match self {
            Self::Open { execution, .. } | Self::Answering { execution, .. } => execution,
        }
    }
}

impl Session {
    pub(crate) fn claim_interaction(
        &self,
        response: &InteractionResponse,
        now_millis: i64,
    ) -> Result<(), ProtocolError> {
        let mut state = self.state();
        let challenge = state
            .interactions
            .get_mut(&response.interaction)
            .ok_or_else(|| {
                protocol_error(StandardErrorCode::NotFound, "interaction is not pending")
            })?;
        match challenge {
            Challenge::Open { execution, opened }
                if now_millis < opened.expires_at_ms
                    && opened.request.accepts(&response.answer) =>
            {
                *challenge = Challenge::Answering {
                    execution: execution.clone(),
                    opened: opened.clone(),
                };
                Ok(())
            }
            Challenge::Open { .. } => Err(protocol_error(
                StandardErrorCode::InvalidPrecondition,
                "interaction answer is incompatible or expired",
            )),
            Challenge::Answering { .. } => Err(protocol_error(
                StandardErrorCode::Conflict,
                "an interaction answer is already admitted",
            )),
        }
    }

    pub(crate) fn release_interaction(&self, id: &InteractionId) {
        if let Some(challenge) = self.state().interactions.get_mut(id) {
            if let Challenge::Answering { execution, opened } = challenge {
                *challenge = Challenge::Open {
                    execution: execution.clone(),
                    opened: opened.clone(),
                };
            }
        }
    }
}

pub(crate) fn record_event(
    challenges: &mut BTreeMap<InteractionId, Challenge>,
    event: &Event,
    limit: usize,
) -> Result<(), ServerError> {
    if let Event::Interaction(observed) = event {
        match &observed.value {
            InteractionEvent::Opened(opened) => {
                if challenges.contains_key(&opened.id) || challenges.len() >= limit {
                    return Err(ServerError::InvalidDurableBinding);
                }
                challenges.insert(
                    opened.id.clone(),
                    Challenge::Open {
                        execution: observed.execution.clone(),
                        opened: opened.clone(),
                    },
                );
            }
            InteractionEvent::Resolved(id)
            | InteractionEvent::Expired(id)
            | InteractionEvent::Cancelled(id) => {
                if let Some(challenge) = challenges.get(id) {
                    if challenge.execution() != &observed.execution {
                        return Err(ServerError::InvalidDurableBinding);
                    }
                }
                challenges.remove(id);
            }
        }
    }
    if event.is_terminal() {
        if let Some(execution) = event.execution() {
            challenges.retain(|_, challenge| challenge.execution() != execution);
        }
    }
    Ok(())
}
