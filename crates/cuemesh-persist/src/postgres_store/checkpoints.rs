use super::*;

#[async_trait]
impl task_checkpoints::CheckpointStore for PostgresStore {
    async fn managed_attempt(&self, run: &str) -> Result<Option<(String, String)>, PersistError> {
        let run = run.to_owned();
        dispatch!(
            self,
            task_checkpoints::CheckpointStore::managed_attempt,
            &run
        )
    }

    async fn task_checkpoints(
        &self,
        id: &str,
        after: i64,
        limit: i64,
    ) -> Result<task_checkpoints::CheckpointPage, PersistError> {
        let id = id.to_owned();
        dispatch!(
            self,
            task_checkpoints::CheckpointStore::task_checkpoints,
            &id,
            after,
            limit
        )
    }

    async fn rewind_task(
        &self,
        request: task_checkpoints::RewindRequest,
    ) -> Result<task_checkpoints::RewindReceipt, PersistError> {
        dispatch!(
            self,
            task_checkpoints::CheckpointStore::rewind_task,
            request
        )
    }

    async fn reconcile_rewind(
        &self,
        attempt: &str,
        checkpoint: &str,
        at: &str,
    ) -> Result<task_checkpoints::RewindReceipt, PersistError> {
        let (attempt, checkpoint, at) = (attempt.to_owned(), checkpoint.to_owned(), at.to_owned());
        dispatch!(
            self,
            task_checkpoints::CheckpointStore::reconcile_rewind,
            &attempt,
            &checkpoint,
            &at
        )
    }

    async fn rewind_origin(
        &self,
        run: &str,
    ) -> Result<Option<task_checkpoints::TaskCheckpoint>, PersistError> {
        let run = run.to_owned();
        dispatch!(self, task_checkpoints::CheckpointStore::rewind_origin, &run)
    }

    async fn rewind_history(
        &self,
        run: &str,
        session: &str,
    ) -> Result<Vec<MessageRecord>, PersistError> {
        let (run, session) = (run.to_owned(), session.to_owned());
        dispatch!(
            self,
            task_checkpoints::CheckpointStore::rewind_history,
            &run,
            &session
        )
    }

    async fn bind_checkpoint_runtime(
        &self,
        task: &TaskRecord,
        at: &str,
        binding: task_checkpoints::RuntimeBinding,
    ) -> Result<(), PersistError> {
        let (task, at) = (task.clone(), at.to_owned());
        dispatch!(
            self,
            task_checkpoints::CheckpointStore::bind_checkpoint_runtime,
            &task,
            &at,
            binding
        )
    }
}
