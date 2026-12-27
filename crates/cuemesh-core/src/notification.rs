//! Explicit, provider-independent notification rules. These never affect execution
//! or access to receipts, events and messages.

use crate::TaskRecord;
use serde::{Deserialize, Serialize};

pub const MAX_CONDITIONS: usize = 16;
pub const MAX_RESULT_CHARS: usize = 256;

/// The validated wire representation is also the immutable policy on a run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Policy")]
pub struct NotificationPolicy(Policy);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Policy {
    Preset(Preset),
    Rules {
        mode: Mode,
        conditions: Vec<Condition>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Preset {
    Always,
    Silent,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    OnCondition,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Condition {
    Failed,
    NeedsInput,
    NeedsApproval,
    Cancelled,
    ResultContains(String),
}

impl TryFrom<Policy> for NotificationPolicy {
    type Error = &'static str;

    fn try_from(policy: Policy) -> Result<Self, Self::Error> {
        if let Policy::Rules { conditions, .. } = &policy {
            if !(1..=MAX_CONDITIONS).contains(&conditions.len()) {
                return Err("notification requires 1 to 16 conditions");
            }
            for condition in conditions {
                if let Condition::ResultContains(text) = condition {
                    if text.trim().is_empty()
                        || text.chars().count() > MAX_RESULT_CHARS
                        || text.chars().any(char::is_control)
                    {
                        return Err(
                            "result_contains requires 1 to 256 nonblank printable characters",
                        );
                    }
                }
            }
        }
        Ok(Self(policy))
    }
}

impl NotificationPolicy {
    /// A filtered workflow owns its final notification. Its individual steps
    /// still surface questions and approvals while the workflow is running.
    pub fn for_workflow_step(&self) -> Self {
        if self.filters_outcomes() {
            Self(Policy::Rules {
                mode: Mode::OnCondition,
                conditions: vec![Condition::NeedsInput, Condition::NeedsApproval],
            })
        } else {
            self.clone()
        }
    }

    /// An explicit `always` uses the same source-specific routing as an omitted policy.
    pub fn filters_outcomes(&self) -> bool {
        !matches!(self.0, Policy::Preset(Preset::Always))
    }

    pub fn checks_result(&self) -> bool {
        matches!(&self.0, Policy::Rules { conditions, .. }
            if conditions.iter().any(|c| matches!(c, Condition::ResultContains(_))))
    }

    /// Match the final result only. Never inspect prompt text, tool input or streamed deltas.
    pub fn allows(&self, status: &str, output: Option<&str>) -> bool {
        if matches!(status, "needs_input" | "needs_approval") {
            return true;
        }
        match &self.0 {
            Policy::Preset(Preset::Always) => true,
            Policy::Preset(Preset::Silent) => status == "failed",
            Policy::Rules { conditions, .. } => {
                conditions.iter().any(|condition| match condition {
                    Condition::Failed => status == "failed",
                    Condition::Cancelled => status == "cancelled",
                    Condition::ResultContains(text) => {
                        status == "completed" && output.is_some_and(|v| v.contains(text))
                    }
                    Condition::NeedsInput | Condition::NeedsApproval => false,
                })
            }
        }
    }
}

impl TaskRecord {
    /// Only validated run options can opt in. Legacy options fall back to normal routing.
    pub fn notification(&self) -> Option<NotificationPolicy> {
        #[derive(Deserialize)]
        struct Options {
            notification: Option<NotificationPolicy>,
        }
        serde_json::from_str::<Options>(self.options_json.as_deref()?)
            .ok()?
            .notification
    }
}
