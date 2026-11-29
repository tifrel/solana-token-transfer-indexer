//! Keeps one initialized worker per registered mint and isolates worker failures.

use std::{collections::HashMap, time::Duration};

use helius_laserstream::{LaserstreamClient, grpc::CommitmentLevel};
use tokio::task::{AbortHandle, JoinSet};

use crate::{Config, Result, database::Database, indexer::MintIndexerWorker, model::Mint};

const REGISTRY_POLL_INTERVAL: Duration = Duration::from_secs(5);

/// Run prepared workers and periodically discover registry additions, removals, and retry candidates.
pub async fn run(
    database: Database,
    workers: Vec<MintIndexerWorker>,
    cfg: Config,
    client: LaserstreamClient,
) -> crate::Result<()> {
    let mut tasks = JoinSet::new();
    let mut active = HashMap::new();
    for worker in workers {
        active.insert(
            worker.address().to_owned(),
            tasks.spawn(worker.run(cfg.yaml)),
        );
    }
    let mut poll = tokio::time::interval(REGISTRY_POLL_INTERVAL);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        poll.tick().await;
        let mints = match tokio::task::block_in_place(|| database.mints()) {
            Ok(mints) => mints,
            Err(error) => {
                eprintln!("Could not refresh the mint registry: {error}");
                continue;
            }
        };
        let current_slot = match client.get_slot(Some(CommitmentLevel::Finalized)).await {
            Ok(response) => response.slot,
            Err(error) => {
                eprintln!("Could not read the finalized slot: {error}");
                continue;
            }
        };
        tokio::task::block_in_place(|| {
            reconcile(mints, &cfg, current_slot, &mut tasks, &mut active)
        });
    }
}

/// Reap completed tasks, cancel removed mints, and initialize only workers that are missing.
fn reconcile(
    mints: Vec<Mint>,
    cfg: &Config,
    current_slot: u64,
    tasks: &mut JoinSet<Result<()>>,
    active: &mut HashMap<String, AbortHandle>,
) {
    while let Some(result) = tasks.try_join_next() {
        match result {
            Ok(Ok(())) => eprintln!("Mint worker ended; retrying on this registry poll"),
            Ok(Err(error)) => {
                eprintln!("Mint worker failed: {error}; retrying on this registry poll")
            }
            Err(error) if !error.is_cancelled() => {
                eprintln!("Mint worker task failed: {error}; retrying on this registry poll");
            }
            Err(_) => {}
        }
    }
    active.retain(|address, task| {
        if !mints.iter().any(|mint| mint.address == *address) {
            task.abort();
            return false;
        }
        !task.is_finished()
    });
    for mint in mints {
        if active.contains_key(&mint.address) {
            continue;
        }
        let address = mint.address.clone();
        match MintIndexerWorker::init(cfg, mint, current_slot) {
            Ok(worker) => {
                active.insert(address, tasks.spawn(worker.run(cfg.yaml)));
            }
            Err(error) => eprintln!("Mint {address} initialization failed: {error}"),
        }
    }
}

#[cfg(test)]
mod tests;
