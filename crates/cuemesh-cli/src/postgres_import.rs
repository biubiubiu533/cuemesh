//! An offline operator command. No HTTP route accepts source paths or DSNs.
use crate::{failure::Failure, home::Home};
use cuemesh_core::platform::{Principal, DEFAULT_TENANT_ID};
use cuemesh_lifecycle::InstanceLock;
use cuemesh_persist::PostgresStore;
use std::path::PathBuf;

#[derive(clap::Args)]
pub(crate) struct Args {
    /// An active account ID from accounts.json, or "default" for the home database.
    #[arg(long)]
    account: String,
    /// Same account registry directory used by the service.
    #[arg(long, env = "CUEMESH_ACCOUNTS_DIR")]
    accounts_dir: Option<PathBuf>,
    /// Only move the legacy artifact metadata for an existing PostgreSQL store.
    #[arg(long)]
    artifacts_only: bool,
}

pub(crate) async fn run(args: Args) -> Result<(), Failure> {
    let home = Home::current();
    let lock_path = home.service_lock();
    let _lock = InstanceLock::acquire(&lock_path)
        .map_err(|err| Failure::lock(err, "A CueMesh service", &lock_path))?;
    let url = std::env::var("CUEMESH_DATABASE_URL").map_err(|_| {
        Failure::configuration("set CUEMESH_DATABASE_URL to the target PostgreSQL database")
    })?;
    let (principal, source, artifacts) = if args.account == DEFAULT_TENANT_ID {
        let artifacts = std::env::var_os("CUEMESH_ARTIFACTS_DIR")
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| home.root().join("artifacts"));
        (Principal::local_owner(), home.database(), artifacts)
    } else {
        let accounts = args
            .accounts_dir
            .filter(|dir| !dir.as_os_str().is_empty())
            .unwrap_or_else(|| home.accounts());
        let (principal, dir) = cuemesh_server::accounts::migration_source(&accounts, &args.account)
            .map_err(Failure::configuration)?;
        (principal, dir.join("cuemesh.db"), dir.join("artifacts"))
    };
    if !args.artifacts_only && !source.is_file() {
        return Err(Failure::configuration(
            "no SQLite source for the selected account",
        ));
    }
    let root = PostgresStore::open_with_pool_size(&url, 1)
        .await
        .map_err(Failure::runtime)?;
    let target = root
        .for_principal(&principal)
        .await
        .map_err(Failure::runtime)?;
    let report = if args.artifacts_only {
        target.import_artifacts(&artifacts).await
    } else {
        target.import_account(&source, Some(&artifacts)).await
    }
    .map_err(Failure::runtime)?;
    println!(
        "{}",
        serde_json::json!({"account": principal.tenant_id, "imported":report})
    );
    Ok(())
}
