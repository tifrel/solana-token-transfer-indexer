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
use rpc::RpcClient;

/// Connection settings and optional diagnostic output, resolved before resource creation.
#[derive(confique::Config)]
struct Config {
    #[config(env = "HELIUS_API_KEY")]
    #[config(validate(!api_key.trim().is_empty(), "must not be empty"))]
    api_key: String,
    #[config(env = "LASERSTREAM_ENDPOINT")]
    #[config(validate(!laserstream_endpoint.trim().is_empty(), "must not be empty"))]
    laserstream_endpoint: String,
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

/// Initialize shared indexing resources.
async fn init(cfg: &Config) -> Result<(Database, u64, RpcClient)> {
    let database = Database::connect(&cfg.database_path)?;
    database.initialize()?;
    let rpc = RpcClient::new(&cfg.rpc_endpoint, &cfg.api_key, cfg.max_rps, cfg.yaml)?;
    let head_slot = rpc.get_slot().await?;
    Ok((database, head_slot, rpc))
}

/// Run the transfer indexer for the registered mints.
#[tokio::main]
async fn main() -> Result<()> {
    let cfg = get_config()?;
    let (database, head_slot, rpc) = init(&cfg).await?;
    supervisor::run(database, head_slot, cfg, rpc).await
}

#[cfg(test)]
mod tests;
