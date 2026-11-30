//! Fetches finalized history using an explicitly configured RPC endpoint.

use std::{num::NonZeroU32, time::Duration};

use reqwest::{Client, Url};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::{
    sync::Mutex,
    time::{Instant, sleep_until},
};

use crate::{Result, transfers::rpc::RpcBlock};

// All mint workers share one request budget, rather than each consuming the configured rate.
static NEXT_REQUEST: Mutex<Option<Instant>> = Mutex::const_new(None);

/// Shares an authenticated HTTP connection pool across finalized history requests.
#[derive(Clone)]
pub struct RpcClient {
    client: Client,
    endpoint: Url,
    request_interval: Duration,
    yaml: bool,
}

impl RpcClient {
    /// Replace endpoint credentials so configuration supplies the only API key.
    pub fn new(endpoint: &str, api_key: &str, max_rps: NonZeroU32, yaml: bool) -> Result<Self> {
        let mut endpoint = Url::parse(endpoint)?;
        if !matches!(endpoint.scheme(), "http" | "https") {
            return Err("RPC endpoint must use http or https".into());
        }
        let query: Vec<_> = endpoint
            .query_pairs()
            .filter(|(name, _)| name != "api-key")
            .map(|(name, value)| (name.into_owned(), value.into_owned()))
            .collect();
        endpoint
            .query_pairs_mut()
            .clear()
            .extend_pairs(query)
            .append_pair("api-key", api_key);
        let client = Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(reqwest::Error::without_url)?;
        Ok(Self {
            client,
            endpoint,
            request_interval: Duration::from_secs_f64(1.0 / f64::from(max_rps.get())),
            yaml,
        })
    }

    /// Compare progress against the same finalized horizon used by the stream.
    pub async fn get_slot(&self) -> Result<u64> {
        self.request("getSlot", json!([{ "commitment": "finalized" }]))
            .await
    }

    /// Enumerate produced blocks; omitted slots in a successful range are skipped slots.
    pub async fn get_blocks(&self, start: u64, end: u64) -> Result<Vec<u64>> {
        self.request(
            "getBlocks",
            json!([start, end, { "commitment": "finalized" }]),
        )
        .await
    }

    /// Fetch raw instructions and resolved addresses; unavailable blocks must stop progress.
    pub async fn get_block(&self, slot: u64) -> Result<RpcBlock> {
        let block: Option<RpcBlock> = self
            .request(
                "getBlock",
                json!([slot, {
                    "commitment": "finalized",
                    "encoding": "json",
                    "transactionDetails": "full",
                    "maxSupportedTransactionVersion": 1,
                    "rewards": false
                }]),
            )
            .await
            .map_err(|error| format!("getBlock slot {slot}: {error}"))?;
        block.ok_or_else(|| format!("getBlock slot {slot}: null block result").into())
    }

    /// Extract the result explicitly: JSON null is a valid result, not a missing field.
    async fn request<T: DeserializeOwned>(&self, method: &str, params: Value) -> Result<T> {
        let http_error = |error: reqwest::Error| -> crate::Error {
            format!("{method}: {}", error.without_url()).into()
        };
        {
            let mut next = NEXT_REQUEST.lock().await;
            if let Some(at) = *next {
                sleep_until(at).await;
            }
            *next = Some(Instant::now() + self.request_interval);
        }
        let mut response: Value = self
            .client
            .post(self.endpoint.clone())
            .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }))
            .send()
            .await
            .map_err(http_error)?
            .error_for_status()
            .map_err(http_error)?
            .json()
            .await
            .map_err(http_error)?;
        if self.yaml {
            print!("---\n{}", serde_yaml_ng::to_string(&response)?);
        }
        if let Some(error) = response.get("error").filter(|error| !error.is_null()) {
            return Err(format!(
                "{method}: JSON-RPC error {}: {}",
                error["code"], error["message"]
            )
            .into());
        }
        let result = response
            .get_mut("result")
            .ok_or_else(|| format!("{method}: missing JSON-RPC result"))?
            .take();
        serde_json::from_value(result).map_err(|error| format!("{method}: {error}").into())
    }
}

#[cfg(test)]
pub(crate) mod tests;
