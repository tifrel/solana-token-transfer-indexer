//! Registry metadata and normalized transfer records shared by decoding, storage, and output.

/// Immutable mint properties and persisted indexing progress for its worker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mint {
    pub address: String,
    pub name: String,
    pub decimals: u8,
    pub standard: TokenStandard,
    /// Last successfully processed slot, including updates with no transfers; absent starts live.
    pub last_indexed_slot: Option<u64>,
}

/// Identifies which token program must have executed a tracked transfer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenStandard {
    Spl,
    Token2022,
}

/// One transfer instruction; source and destination are token accounts, not wallets.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Transfer {
    pub instruction_index: u32,
    /// Position within the outer instruction's CPI list; absent for an outer transfer.
    pub inner_instruction_index: Option<u32>,
    pub mint: String,
    pub source: String,
    pub destination: String,
    pub source_owner: Option<String>,
    pub destination_owner: Option<String>,
    /// Gross amount in the mint's smallest unit, before any Token-2022 fee.
    pub amount: u64,
    /// Explicit Token-2022 fee, when present; absence does not imply a zero fee.
    pub fee: Option<u64>,
}

/// A successful transaction and only the transfers belonging to the tracked mint.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct TransactionTransfers {
    pub slot: u64,
    pub signature: String,
    pub transaction_index: u64,
    pub transfers: Vec<Transfer>,
}
