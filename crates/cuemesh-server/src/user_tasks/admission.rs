use super::*;

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RequestHint {
    pub intent: Option<Intent>,
    #[serde(alias = "targetId")]
    target_id: Option<String>,
    #[serde(alias = "targetAlias")]
    target_alias: Option<String>,
    alias: Option<String>,
    summary: Option<String>,
}

impl RequestHint {
    pub(crate) fn registration(
        self,
        state: &AppState,
        text: &str,
    ) -> Result<Registration, ServerError> {
        let intent = self.intent.unwrap_or(Intent::New);
        match (&intent, &self.target_id, &self.target_alias) {
            (Intent::New, None, None) => {}
            (Intent::New, _, _) => {
                return Err(ServerError::InvalidRequest(
                    "use correct, resume or reopen to target an existing task".into(),
                ))
            }
            (_, Some(id), None) => conversations::identifier(id, "target_id")?,
            (_, None, Some(_)) => {}
            _ => {
                return Err(ServerError::Conflict(
                    "choose one task ID or current alias before continuing".into(),
                ))
            }
        }
        let summary = match self.summary.as_deref() {
            Some(raw) => bounded_text(state, raw, 160)?,
            None => stream_privacy::Stream::new(state)
                .complete(text)
                .split_whitespace()
                .take(160)
                .collect::<Vec<_>>()
                .join(" ")
                .chars()
                .take(160)
                .collect(),
        };
        if summary.is_empty() {
            return Err(ServerError::InvalidRequest("empty task summary".into()));
        }
        Ok(Registration {
            intent,
            target_id: self.target_id,
            target_alias: self
                .target_alias
                .as_deref()
                .map(|name| alias(state, name))
                .transpose()?,
            alias: self
                .alias
                .as_deref()
                .map(|name| alias(state, name))
                .transpose()?,
            summary,
            summary_supplied: self.summary.is_some(),
            call_id: None,
            source_digest: None,
        })
    }

    /// Only interpret deliberately addressed task forms. "It" and "the last
    /// one" are not stable identifiers, even if there is just one active run.
    pub(crate) fn from_text(text: &str) -> Result<Self, ServerError> {
        let normalized = text.trim().to_lowercase();
        for (prefix, intent) in [
            ("correct task ", Intent::Correct),
            ("change task ", Intent::Correct),
            ("revise task ", Intent::Correct),
            ("修改任务", Intent::Correct),
            ("更正任务", Intent::Correct),
            ("纠正任务", Intent::Correct),
            ("resume task ", Intent::Resume),
            ("continue task ", Intent::Resume),
            ("继续任务", Intent::Resume),
            ("reopen task ", Intent::Reopen),
            ("重新打开任务", Intent::Reopen),
        ] {
            if let Some(rest) = normalized.strip_prefix(prefix) {
                let token = rest
                    .trim_start()
                    .split([' ', ':', '：', ',', '，', '。'])
                    .next()
                    .unwrap_or_default();
                if !token.is_empty() {
                    let mut hint = Self {
                        intent: Some(intent),
                        ..Default::default()
                    };
                    if token.starts_with("ut_") {
                        hint.target_id = Some(token.into());
                    } else {
                        hint.target_alias = Some(token.into());
                    }
                    return Ok(hint);
                }
                return Err(ServerError::Conflict(
                    "choose the task ID or temporary name".into(),
                ));
            }
        }
        if [
            "correction:",
            "change that task",
            "change it to ",
            "revise the previous task",
            "改一下那个任务",
            "更正：",
            "改成",
            "把刚才的任务",
        ]
        .iter()
        .any(|s| normalized.starts_with(s))
        {
            return Err(ServerError::Conflict(
                "which task should be corrected?".into(),
            ));
        }
        Ok(Self::default())
    }

    pub(crate) async fn for_voice(
        state: &AppState,
        session: &str,
        text: &str,
    ) -> Result<Self, ServerError> {
        let utterance = text
            .trim()
            .trim_end_matches(['.', '!', '。', '！'])
            .to_lowercase();
        if !matches!(
            utterance.as_str(),
            "continue" | "resume" | "continue please" | "继续" | "继续吧" | "接着做"
        ) {
            return Self::from_text(text);
        }
        let recovery = recover(state, session).await?;
        if recovery["can_offer_resume"] != true
            || recovery["checkpoints"]
                .as_array()
                .is_none_or(|rows| rows.len() != 1)
        {
            return Err(ServerError::Conflict(
                "check pending actions and identify one open task before resuming".into(),
            ));
        }
        let id = recovery
            .pointer("/checkpoints/0/task/id")
            .and_then(Value::as_str)
            .ok_or_else(|| ServerError::Conflict("no matching task to resume".into()))?;
        Ok(Self {
            intent: Some(Intent::Resume),
            target_id: Some(id.into()),
            ..Default::default()
        })
    }
}

pub(crate) fn text_registration(
    state: &AppState,
    text: &str,
    context: Option<&Value>,
    hint: Option<RequestHint>,
    direct: bool,
) -> Result<Option<Registration>, ServerError> {
    if !direct {
        if hint.is_some() {
            return Err(ServerError::InvalidRequest(
                "only direct requests accept user_task".into(),
            ));
        }
        return Ok(None);
    }
    // Reusable preferences are handled by personal memory, not task notes.
    if hint.is_none()
        && ([
            "remember:",
            "forget:",
            "记住：",
            "请记住：",
            "忘记：",
            "忘掉：",
        ]
        .iter()
        .any(|prefix| text.trim().to_lowercase().starts_with(prefix))
            || context.is_some_and(|ctx| {
                ctx.pointer("/attrs/non_actionable") == Some(&Value::Bool(true))
            }))
    {
        return Ok(None);
    }
    let hint = match hint {
        Some(h) => h,
        None => RequestHint::from_text(text)?,
    };
    Ok(Some(hint.registration(state, text)?))
}

pub(crate) async fn attach_receipt(
    state: &AppState,
    run: &TaskRecord,
    receipt: &mut Value,
) -> Result<(), ServerError> {
    if let Some(task) = state.store.task_for_run(&run.id).await? {
        receipt["user_task_id"] = json!(task.id);
    }
    Ok(())
}
