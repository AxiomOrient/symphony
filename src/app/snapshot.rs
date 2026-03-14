use serde::Serialize;

use crate::domain::state::OrchestratorState;

#[derive(Debug, Clone, Serialize)]
pub struct Snapshot {
    pub running_count: usize,
    pub claimed_count: usize,
    pub retry_count: usize,
    pub completed_count: usize,
    pub state: OrchestratorState,
}

impl Snapshot {
    pub fn from_state(state: &OrchestratorState) -> Self {
        Self {
            running_count: state.running.len(),
            claimed_count: state.claimed.len(),
            retry_count: state.retry_attempts.len(),
            completed_count: state.completed.len(),
            state: state.clone(),
        }
    }
}
