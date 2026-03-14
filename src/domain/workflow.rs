use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkflowDefinition {
    pub config: serde_json::Map<String, Value>,
    pub prompt_template: String,
}

impl WorkflowDefinition {
    pub fn empty() -> Self {
        Self {
            config: serde_json::Map::new(),
            prompt_template: String::new(),
        }
    }
}
