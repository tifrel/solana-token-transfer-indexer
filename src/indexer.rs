//! Initializes and consumes one finalized mint subscription with its own database connection.

use futures_util::{StreamExt, stream::BoxStream};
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
    model::{Mint, TransactionTransfers},
    transfers::extract_transfers,
};

/// Owns one mint's connection, registry snapshot, and prepared subscription stream.
pub struct MintIndexerWorker {
    database: Database,
    mint: Mint,
    stream: BoxStream<'static, std::result::Result<SubscribeUpdate, LaserstreamError>>,
}

impl MintIndexerWorker {
    /// Prepare resources for a loaded mint; the SDK connects when the stream is polled.
    pub fn init(cfg: &crate::Config, mint: Mint) -> crate::Result<Self> {
        let database = Database::open(&cfg.database_path)?;
        let config = LaserstreamConfig::new(cfg.endpoint.clone(), cfg.api_key.clone());
        let (stream, _handle) = subscribe(config, subscription_request(&mint));
        Ok(Self {
            database,
            mint,
            stream: stream.boxed(),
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
    ) -> crate::Result<Option<TransactionTransfers>> {
        let transfers = extract_transfers(transaction, &self.mint)?;
        if let Some(transfers) = &transfers {
            self.database
                .persist_transaction(&self.mint.address, transfers)?;
        }
        Ok(transfers)
    }

    /// Handle one gRPC update synchronously, emitting output only after persistence succeeds.
    fn handle_update(&mut self, update: SubscribeUpdate, yaml: bool) -> crate::Result<()> {
        match update.update_oneof {
            Some(UpdateOneof::Slot(slot)) if slot.status == SlotStatus::SlotFinalized as i32 => {
                self.database.record_slot(&self.mint.address, slot.slot)?;
            }
            Some(UpdateOneof::Transaction(transaction)) => {
                let Some(transfers) = self.process(&transaction)? else {
                    return Ok(());
                };
                eprintln!(
                    "{} @ {}: {} transfers",
                    self.mint.name,
                    transfers.slot,
                    transfers.transfers.len()
                );
                if yaml {
                    print!("---\n{}", serde_yaml_ng::to_string(&transfers)?);
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Consume the prepared stream and attach the mint address to stream or processing errors.
    pub async fn run(mut self, yaml: bool) -> crate::Result<()> {
        while let Some(update) = self.stream.next().await {
            tokio::task::block_in_place(|| self.handle_update(update?, yaml))
                .map_err(|error| format!("mint {}: {error}", self.mint.address))?;
        }
        Err(format!("mint {}: LaserStream subscription ended", self.mint.address).into())
    }
}

/// Subscribe to finalized mint transactions and slot progress, replaying the saved slot inclusively.
fn subscription_request(mint: &Mint) -> SubscribeRequest {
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
        from_slot: mint.last_indexed_slot,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests;
