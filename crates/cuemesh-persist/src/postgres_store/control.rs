use super::*;
use crate::run_control::{Commit, Control, ControlStore, Effect, Question};

#[async_trait]
impl ControlStore for PostgresStore {
    async fn control_receipt(&self, control: &Control) -> Result<Option<Value>, PersistError> {
        let control = control.clone();
        dispatch!(self, ControlStore::control_receipt, &control)
    }

    async fn apply_control(
        &self,
        control: Control,
        effect: Effect,
    ) -> Result<Commit, PersistError> {
        dispatch!(self, ControlStore::apply_control, control, effect)
    }

    async fn control_page(&self, run: &str, after: i64, limit: i64) -> Result<Value, PersistError> {
        let run = run.to_owned();
        dispatch!(self, ControlStore::control_page, &run, after, limit)
    }

    async fn channel_owns_run(
        &self,
        channel: &str,
        conversation: &str,
        run: &str,
    ) -> Result<bool, PersistError> {
        let (channel, conversation, run) =
            (channel.to_owned(), conversation.to_owned(), run.to_owned());
        dispatch!(
            self,
            ControlStore::channel_owns_run,
            &channel,
            &conversation,
            &run
        )
    }

    async fn runtime_ready(&self, task: &TaskRecord) -> Result<bool, PersistError> {
        let task = task.clone();
        dispatch!(self, ControlStore::runtime_ready, &task)
    }

    async fn taken_over(&self, run: &str) -> Result<bool, PersistError> {
        let run = run.to_owned();
        dispatch!(self, ControlStore::taken_over, &run)
    }

    async fn ask_question(
        &self,
        task: &TaskRecord,
        question: Question,
    ) -> Result<(), PersistError> {
        let task = task.clone();
        dispatch!(self, ControlStore::ask_question, &task, question)
    }

    async fn pending_questions(
        &self,
        run: Option<&str>,
        limit: i64,
    ) -> Result<Vec<Question>, PersistError> {
        let run = run.map(str::to_owned);
        dispatch!(self, ControlStore::pending_questions, run.as_deref(), limit)
    }

    async fn expire_question(
        &self,
        task: &TaskRecord,
        request: &str,
    ) -> Result<bool, PersistError> {
        let (task, request) = (task.clone(), request.to_owned());
        dispatch!(self, ControlStore::expire_question, &task, &request)
    }
}
