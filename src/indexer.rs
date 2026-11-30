//! Initializes a mint's replay boundary, then selects historical catch-up or finalized streaming.

use futures_util::{
    StreamExt,
    stream::{self, BoxStream},
};
use helius_laserstream::{
    LaserstreamConfig, LaserstreamError,
    grpc::{
        CommitmentLevel, SlotStatus, SubscribeRequest, SubscribeRequestFilterSlots,
        SubscribeRequestFilterTransactions, SubscribeUpdate, SubscribeUpdateTransaction,
        subscribe_update::UpdateOneof,
    },
    subscribe,
};

use crate::{
    database::Database,
    model::{Mint, Transfer},
    rpc::RpcClient,
    transfers::{extract_transfers, rpc::transaction_update},
};

const BACKFILL_PAGE_SLOTS: u64 = 360;

/// Owns one mint's database, historical RPC client, and prepared subscription stream.
pub struct MintIndexerWorker {
    database: Database,
    mint: Mint,
    stream: BoxStream<'static, std::result::Result<SubscribeUpdate, LaserstreamError>>,
    /// Latest sampled finalized chain head, separate from this worker's progress.
    head_slot: u64,
    /// Inclusive replay boundary, advanced only after its database checkpoint succeeds.
    last_indexed_slot: u64,
    backfill_threshold: u64,
    rpc: RpcClient,
    stream_config: LaserstreamConfig,
}

impl MintIndexerWorker {
    /// Persist a missing starting boundary and prepare a stream; the SDK connects only when polled.
    pub fn init(
        cfg: &crate::Config,
        mint: Mint,
        last_indexed_slot: Option<u64>,
        head_slot: u64,
        rpc: &RpcClient,
    ) -> crate::Result<Self> {
        let database = Database::open(&cfg.database_path)?;
        let last_indexed_slot = match last_indexed_slot {
            Some(slot) => slot,
            None => database.initialize_start_slot(
                &mint.address,
                head_slot.saturating_sub(cfg.backfill_interval_default),
            )?,
        };

        let config = LaserstreamConfig::new(cfg.endpoint.clone(), cfg.api_key.clone());
        let (stream, _handle) = subscribe(
            config.clone(),
            subscription_request(&mint, last_indexed_slot),
        );
        Ok(Self {
            database,
            mint,
            stream: stream.boxed(),
            head_slot,
            last_indexed_slot,
            backfill_threshold: cfg.backfill_threshold,
            rpc: rpc.clone(),
            stream_config: config,
        })
    }

    /// Expose the stable registry key used to prevent duplicate active workers.
    pub fn address(&self) -> &str {
        &self.mint.address
    }

    /// A decode or database error must stop consumption rather than skip data.
    fn process(
        &mut self,
        transaction: &SubscribeUpdateTransaction,
    ) -> crate::Result<Vec<Transfer>> {
        let transfers = extract_transfers(transaction, &self.mint)?;
        self.database.write_transfers(&transfers)?;
        Ok(transfers)
    }

    /// Persist finalized slot progress and transfers from one received gRPC update.
    fn handle_update(&mut self, update: SubscribeUpdate) -> crate::Result<()> {
        match update.update_oneof {
            Some(UpdateOneof::Slot(slot)) if slot.status == SlotStatus::SlotFinalized as i32 => {
                self.database.record_slot(&self.mint.address, slot.slot)?;
                self.last_indexed_slot = self.last_indexed_slot.max(slot.slot);
            }
            Some(UpdateOneof::Transaction(transaction)) => {
                let transfers = self.process(&transaction)?;
                if transfers.is_empty() {
                    return Ok(());
                }
                eprintln!(
                    "{} @ {}: {} transfers",
                    self.mint.name,
                    transaction.slot,
                    transfers.len()
                );
            }
            _ => {}
        }
        Ok(())
    }

    /// A slot exactly at the threshold can be replayed by LaserStream; older history needs backfill.
    fn needs_backfill(&self) -> bool {
        self.head_slot.saturating_sub(self.last_indexed_slot) > self.backfill_threshold
    }

    /// Process one bounded slot range, retaining the unfiltered block's transaction indexes.
    async fn backfill_batch(&mut self, through_slot: u64) -> crate::Result<()> {
        let start = self.last_indexed_slot;
        let end = through_slot.min(start.saturating_add(BACKFILL_PAGE_SLOTS - 1));
        let started = std::time::Instant::now();
        let slots = self.rpc.get_blocks(start, end).await?;
        if slots.iter().any(|slot| *slot < start || *slot > end)
            || slots.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(
                format!("getBlocks returned an invalid slot list for {start}..={end}").into(),
            );
        }
        let block_count = slots.len();
        let history = self.rpc.clone();
        let mut blocks = stream::iter(slots)
            .map(|slot| {
                let history = &history;
                async move { (slot, history.get_block(slot).await) }
            })
            // Fetch concurrently but yield in slot order, so checkpoints never skip a failed block.
            .buffered(BACKFILL_PAGE_SLOTS as usize);

        while let Some((slot, block)) = blocks.next().await {
            let block = block?;
            tokio::task::block_in_place(|| -> crate::Result<()> {
                let transactions = block
                    .transactions
                    .ok_or("getBlock is missing transactions")?;
                for (index, transaction) in transactions.into_iter().enumerate() {
                    // The RPC adapter mirrors match_mints, then feeds the unchanged live decoder.
                    let Some(update) =
                        transaction_update(slot, index, transaction, &self.mint.address)?
                    else {
                        continue;
                    };
                    self.process(&update)?;
                }
                self.database.record_slot(&self.mint.address, slot)?;
                self.last_indexed_slot = slot;
                Ok(())
            })
            .map_err(|error| format!("historical block {slot}: {error}"))?;
        }
        // A successful getBlocks response also accounts for skipped slots and empty trailing ranges.
        tokio::task::block_in_place(|| self.database.record_slot(&self.mint.address, end))?;
        self.last_indexed_slot = end;
        let elapsed = started.elapsed().as_secs_f64();
        eprintln!(
            "{}: backfill at slot {end} ({} slots behind, {:.1} blocks/s)",
            self.mint.name,
            self.head_slot.saturating_sub(end),
            block_count as f64 / elapsed
        );
        Ok(())
    }

    /// Refresh the finalized head between pages, then rebuild replay from the committed boundary.
    async fn catch_up(&mut self) -> crate::Result<()> {
        if !self.needs_backfill() {
            return Ok(());
        }
        eprintln!(
            "{}: backfill from slot {}",
            self.mint.name, self.last_indexed_slot
        );
        while self.needs_backfill() {
            // Full pages leave room inside the replay window as the finalized head advances.
            self.backfill_batch(self.head_slot).await?;
            // Once caught up to the sampled head, stream replay covers newly finalized slots.
            if self.last_indexed_slot == self.head_slot {
                break;
            }
            self.head_slot = self.rpc.get_slot().await?;
        }
        let (stream, _handle) = subscribe(
            self.stream_config.clone(),
            subscription_request(&self.mint, self.last_indexed_slot),
        );
        self.stream = stream.boxed();
        Ok(())
    }

    /// Catch up iteratively before polling the prepared stream; errors retain the mint address.
    pub async fn run(mut self, yaml: bool) -> crate::Result<()> {
        self.catch_up()
            .await
            .map_err(|error| format!("mint {}: {error}", self.mint.address))?;
        eprintln!(
            "{}: streaming from slot {}",
            self.mint.name, self.last_indexed_slot
        );
        while let Some(update) = self.stream.next().await {
            tokio::task::block_in_place(|| {
                let update = update?;
                if yaml {
                    println!("{update:#?}");
                }
                self.handle_update(update)
            })
            .map_err(|error| format!("mint {}: {error}", self.mint.address))?;
        }
        Err(format!("mint {}: LaserStream subscription ended", self.mint.address).into())
    }
}

/// Subscribe to finalized mint transactions and slot progress, replaying the saved slot inclusively.
fn subscription_request(mint: &Mint, last_indexed_slot: u64) -> SubscribeRequest {
    SubscribeRequest {
        slots: [(
            "progress".to_string(),
            SubscribeRequestFilterSlots {
                filter_by_commitment: Some(true),
                ..Default::default()
            },
        )]
        .into(),
        transactions: [(
            "transfers".to_string(),
            SubscribeRequestFilterTransactions {
                vote: Some(false),
                failed: Some(false),
                account_include: vec![mint.address.clone()],
                match_mints: true,
                ..Default::default()
            },
        )]
        .into(),
        commitment: Some(CommitmentLevel::Finalized as i32),
        // The saved slot is an inclusive processing boundary. Idempotent database writes make sure that duplicate
        // processing does not lead to artifacts, while inclusivity for the boundary makes sure that we do not miss
        // transactions in mid-block crashes. This makes use of the ordering guarantee for finalized commitment, and
        // would not work with processed commitment.
        from_slot: Some(last_indexed_slot),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests;
