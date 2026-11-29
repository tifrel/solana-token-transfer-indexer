//! Resolves configuration, initializes all resources, then starts mint-worker supervision.

mod database;
mod indexer;
mod model;
mod supervisor;
mod transfers;

#[cfg(test)]
mod test_support;

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

use confique::Config as _;
use database::Database;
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
    #[config(env = "DATABASE_PATH")]
    #[config(validate(!database_path.trim().is_empty(), "must not be empty"))]
    #[config(validate(database_path != ":memory:", "must be a file shared by mint workers"))]
    database_path: String,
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

/// Create the schema and seeds once, then prepare a subscription for each registered mint.
fn init(cfg: &Config) -> Result<(Database, Vec<MintIndexerWorker>)> {
    let database = Database::open(&cfg.database_path)?;
    database.initialize()?;
    let mut workers = Vec::new();
    for mint in database.mints()? {
        let address = mint.address.clone();
        match MintIndexerWorker::init(cfg, mint) {
            Ok(worker) => workers.push(worker),
            Err(error) => eprintln!("Mint {address} initialization failed: {error}"),
        }
    }
    Ok((database, workers))
}

/// Keep configuration and resource acquisition ahead of the long-running processing phase.
#[tokio::main]
async fn main() -> Result<()> {
    let cfg = get_config()?;
    let (database, workers) = init(&cfg)?;
    supervisor::run(database, workers, cfg).await
}

#[cfg(test)]
mod tests;
