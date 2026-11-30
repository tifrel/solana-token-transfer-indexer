//! Resolves configuration, initializes all resources, then starts mint-worker supervision.

mod database;
mod indexer;
mod model;
mod rpc;
mod supervisor;
mod transfers;

#[cfg(test)]
mod test_support;

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

use std::num::NonZeroU32;

use confique::Config as _;
use database::Database;
use helius_laserstream::{LaserstreamClient, LaserstreamConfig, grpc::CommitmentLevel};
use indexer::MintIndexerWorker;

/// Connection settings and optional diagnostic output, resolved before resource creation.
#[derive(confique::Config)]
struct Config {
    #[config(env = "HELIUS_API_KEY")]
    #[config(validate(!api_key.trim().is_empty(), "must not be empty"))]
    api_key: String,
    #[config(env = "LASERSTREAM_ENDPOINT")]
    #[config(validate(!endpoint.trim().is_empty(), "must not be empty"))]
    endpoint: String,
    #[config(env = "HELIUS_RPC_ENDPOINT")]
    #[config(validate(!rpc_endpoint.trim().is_empty(), "must not be empty"))]
    rpc_endpoint: String,
    #[config(env = "HELIUS_MAX_RPS", default = 10)]
    max_rps: NonZeroU32,
    #[config(env = "DATABASE_PATH")]
    #[config(validate(!database_path.trim().is_empty(), "must not be empty"))]
    #[config(validate(database_path != ":memory:", "must be a file shared by mint workers"))]
    database_path: String,
    #[config(env = "BACKFILL_THRESHOLD")]
    backfill_threshold: u64,
    #[config(env = "BACKFILL_INTERVAL_DEFAULT")]
    backfill_interval_default: u64,
    #[config(env = "YAML", default = false)]
    yaml: bool,
}

/// Load local settings without overriding values already supplied by the environment.
fn get_config() -> Result<Config> {
    match dotenvy::dotenv() {
        Ok(_) => {}
        Err(dotenvy::Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(Config::builder().env().load()?)
}

/// Initialize storage and the slot-query client before preparing mint workers.
async fn init(cfg: &Config) -> Result<(Database, Vec<MintIndexerWorker>, LaserstreamClient)> {
    let database = Database::open(&cfg.database_path)?;
    database.initialize()?;
    let client = LaserstreamClient::connect(LaserstreamConfig::new(
        cfg.endpoint.clone(),
        cfg.api_key.clone(),
    ))
    .await?;
    let current_slot = client
        .get_slot(Some(CommitmentLevel::Finalized))
        .await?
        .slot;
    let workers = init_workers(cfg, &database, current_slot)?;
    Ok((database, workers, client))
}

/// Prepare each mint against the same finalized head, without another network lookup.
fn init_workers(
    cfg: &Config,
    database: &Database,
    current_slot: u64,
) -> Result<Vec<MintIndexerWorker>> {
    let mut workers = Vec::new();
    for mint in database.mints()? {
        let address = mint.address.clone();
        match MintIndexerWorker::init(cfg, mint, current_slot) {
            Ok(worker) => workers.push(worker),
            Err(error) => eprintln!("Mint {address} initialization failed: {error}"),
        }
    }
    Ok(workers)
}

/// Keep configuration and resource acquisition ahead of the long-running processing phase.
#[tokio::main]
async fn main() -> Result<()> {
    let cfg = get_config()?;
    let (database, workers, client) = init(&cfg).await?;
    supervisor::run(database, workers, cfg, client).await
}

#[cfg(test)]
mod tests;
