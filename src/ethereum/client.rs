use std::time::Duration;

use alloy::{
    eips::{BlockId, BlockNumberOrTag},
    providers::{DynProvider, Provider, ProviderBuilder},
    rpc::types::{Block, TransactionReceipt},
};
use anyhow::{Context, anyhow, ensure};
use serde::Serialize;
use tokio::time::{sleep, timeout};

use crate::config::{AppConfig, FinalityTag};

#[derive(Debug, Clone, Serialize)]
pub struct EthereumNodeStatus {
    pub network_id: String,
    pub rpc_provider: String,
    pub chain_id: u64,
    pub client_version: String,
    pub latest_block: u64,
    pub finalized_block: u64,
    pub block_receipts_available: bool,
    pub internal_traces_available: bool,
}

#[derive(Debug)]
pub struct FetchedRpcBlock {
    pub block: Block,
    pub receipts: Vec<TransactionReceipt>,
    pub attempts: u32,
}

#[derive(Clone)]
pub struct EthereumRpc {
    provider: DynProvider,
    network_id: String,
    rpc_provider: String,
    expected_chain_id: u64,
    finality_tag: FinalityTag,
    deadline: Duration,
    max_retries: u32,
    retry_base_delay: Duration,
}

impl EthereumRpc {
    pub async fn connect(config: &AppConfig) -> anyhow::Result<Self> {
        let provider = ProviderBuilder::new()
            .connect(&config.eth_rpc_url)
            .await
            .with_context(|| {
                format!(
                    "failed to connect to configured {} Ethereum RPC",
                    config.eth_rpc_provider
                )
            })?
            .erased();
        let client = Self {
            provider,
            network_id: config.eth_network_id.clone(),
            rpc_provider: config.eth_rpc_provider.clone(),
            expected_chain_id: config.eth_expected_chain_id,
            finality_tag: config.eth_finality_tag,
            deadline: Duration::from_secs(config.rpc_timeout_seconds),
            max_retries: config.eth_rpc_max_retries,
            retry_base_delay: Duration::from_millis(config.eth_rpc_retry_base_delay_ms),
        };
        client.validate_chain_id().await?;
        Ok(client)
    }

    pub async fn status(&self) -> anyhow::Result<EthereumNodeStatus> {
        let chain_id = self.chain_id().await?;
        let client_version = timeout(self.deadline, self.provider.get_client_version())
            .await
            .context("Ethereum client-version request timed out")??;
        let latest_block = timeout(self.deadline, self.provider.get_block_number())
            .await
            .context("Ethereum latest-block request timed out")??;
        let finalized_block = self.finalized_block_number().await?;

        Ok(EthereumNodeStatus {
            network_id: self.network_id.clone(),
            rpc_provider: self.rpc_provider.clone(),
            chain_id,
            client_version,
            latest_block,
            finalized_block,
            block_receipts_available: true,
            internal_traces_available: false,
        })
    }

    pub async fn finalized_block_number(&self) -> anyhow::Result<u64> {
        let finality_tag = match self.finality_tag {
            FinalityTag::Finalized => BlockNumberOrTag::Finalized,
            FinalityTag::Safe => BlockNumberOrTag::Safe,
        };
        let finalized = timeout(
            self.deadline,
            self.provider.get_block_by_number(finality_tag),
        )
        .await
        .context("Ethereum finalized-block request timed out")??
        .ok_or_else(|| anyhow!("Ethereum RPC did not return a finalized block"))?;
        Ok(finalized.header.number)
    }

    pub async fn fetch_block(&self, block_number: u64) -> anyhow::Result<FetchedRpcBlock> {
        let mut last_error = None;
        for attempt in 1..=self.max_retries {
            match self.fetch_block_once(block_number).await {
                Ok((block, receipts)) => {
                    return Ok(FetchedRpcBlock {
                        block,
                        receipts,
                        attempts: attempt,
                    });
                }
                Err(error) => {
                    last_error = Some(error);
                    if attempt < self.max_retries {
                        let multiplier = 1_u32 << (attempt - 1).min(5);
                        sleep(self.retry_base_delay * multiplier).await;
                    }
                }
            }
        }

        Err(last_error.unwrap_or_else(|| anyhow!("Ethereum RPC retry loop did not execute")))
            .with_context(|| {
                format!(
                    "failed to fetch Ethereum block {block_number} after {} attempts",
                    self.max_retries
                )
            })
    }

    async fn validate_chain_id(&self) -> anyhow::Result<()> {
        let chain_id = self.chain_id().await?;
        ensure!(
            chain_id == self.expected_chain_id,
            "Ethereum RPC returned chain id {chain_id}, expected {}",
            self.expected_chain_id
        );
        Ok(())
    }

    async fn chain_id(&self) -> anyhow::Result<u64> {
        timeout(self.deadline, self.provider.get_chain_id())
            .await
            .context("Ethereum chain-id request timed out")?
            .context("Ethereum chain-id request failed")
    }

    async fn fetch_block_once(
        &self,
        block_number: u64,
    ) -> anyhow::Result<(Block, Vec<TransactionReceipt>)> {
        let block_id = BlockId::Number(BlockNumberOrTag::Number(block_number));
        let request = async {
            tokio::try_join!(
                self.provider
                    .get_block_by_number(BlockNumberOrTag::Number(block_number))
                    .full(),
                self.provider.get_block_receipts(block_id),
            )
        };
        let (block, receipts) = timeout(self.deadline, request)
            .await
            .with_context(|| format!("Ethereum block {block_number} request timed out"))??;
        let block = block.ok_or_else(|| anyhow!("Ethereum block {block_number} was not found"))?;
        let receipts = receipts
            .ok_or_else(|| anyhow!("Ethereum receipts for block {block_number} were not found"))?;
        ensure!(
            block.header.number == block_number,
            "Ethereum RPC returned block {} for requested block {block_number}",
            block.header.number
        );
        Ok((block, receipts))
    }
}

pub async fn probe_node(config: &AppConfig) -> anyhow::Result<EthereumNodeStatus> {
    EthereumRpc::connect(config).await?.status().await
}
