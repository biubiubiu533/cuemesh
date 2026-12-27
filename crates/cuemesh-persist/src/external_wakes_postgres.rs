//! Run the same binding transactions on a dedicated PostgreSQL worker.
use super::*;
use crate::external_wakes::{
    BindingClaim, ExternalBinding, ExternalEvent, ExternalWakeStore, NewExternalBinding,
};

#[async_trait]
impl ExternalWakeStore for PostgresStore {
    async fn bind_external(
        &self,
        new: NewExternalBinding,
    ) -> Result<ExternalBinding, PersistError> {
        dispatch!(self, ExternalWakeStore::bind_external, new)
    }

    async fn external_bindings(&self, run: &str) -> Result<Vec<ExternalBinding>, PersistError> {
        let run = run.to_owned();
        dispatch!(self, ExternalWakeStore::external_bindings, &run)
    }

    async fn unbind_external(
        &self,
        run: &str,
        binding: &str,
        claim: Option<BindingClaim>,
    ) -> Result<(), PersistError> {
        let (run, binding) = (run.to_owned(), binding.to_owned());
        dispatch!(
            self,
            ExternalWakeStore::unbind_external,
            &run,
            &binding,
            claim
        )
    }

    async fn receive_external_event(&self, event: ExternalEvent) -> Result<i64, PersistError> {
        dispatch!(self, ExternalWakeStore::receive_external_event, event)
    }

    async fn pending_external_wakes(&self) -> Result<Vec<ExternalBinding>, PersistError> {
        dispatch!(self, ExternalWakeStore::pending_external_wakes)
    }

    async fn admit_external_wake(
        &self,
        expected: &ExternalBinding,
        task: &TaskRecord,
        fingerprint: &str,
    ) -> Result<bool, PersistError> {
        let (expected, task, fingerprint) =
            (expected.clone(), task.clone(), fingerprint.to_owned());
        dispatch!(
            self,
            ExternalWakeStore::admit_external_wake,
            &expected,
            &task,
            &fingerprint
        )
    }
}
