//! Registry metadata and normalized transfer records shared by decoding and storage.

use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ValueRef};
use rusqlite_derive::RusqliteFetch;

/// Immutable properties of a registered token mint.
#[derive(Clone, Debug, PartialEq, Eq, RusqliteFetch)]
#[rusqlite(table = "mints")]
pub struct Mint {
    pub address: String,
    pub name: String,
    pub decimals: u8,
    pub standard: TokenStandard,
}

/// Identifies which token program must have executed a tracked transfer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenStandard {
    Spl,
    Token2022,
}

impl FromSql for TokenStandard {
    /// Read the token program standard stored in SQLite.
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        match value.as_str()? {
            "spl" => Ok(Self::Spl),
            "token-2022" => Ok(Self::Token2022),
            value => Err(FromSqlError::Other(
                format!("unknown token standard {value}").into(),
            )),
        }
    }
}

/// The executed instruction variant, independent of the mint's token program.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferType {
    Transfer,
    TransferChecked,
    TransferCheckedWithFee,
}

/// One transfer instruction; source and destination are token accounts, not wallets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Transfer {
    pub slot: u64,
    /// First transaction signature, used as its transaction identifier.
    pub signature: String,
    /// Position of the transaction within the block.
    pub transaction_index: u64,
    /// Associated transfer instruction variant.
    pub transfer_type: TransferType,
    /// Position of the outer instruction in the transaction.
    pub instruction_index: u32,
    /// Position within the outer instruction's CPI list; absent for an outer transfer.
    pub inner_instruction_index: Option<u32>,
    /// Mint address identifying the transferred token.
    pub mint: String,
    /// Transfer source account.
    pub source: String,
    /// Transfer destination account.
    pub destination: String,
    /// Owner of the transfer source account obtained from balance snapshots.
    pub source_owner: Option<String>,
    /// Owner of the transfer destination account obtained from balance snapshots.
    pub destination_owner: Option<String>,
    /// Gross amount in the mint's smallest unit, before any Token-2022 fee.
    pub amount: u64,
    /// Expected Token-2022 fee if present, absence does not imply a zero fee.
    pub fee: Option<u64>,
}
