use anyhow::{Context, ensure};
use clickhouse::{Client, Row, RowOwned, RowWrite};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::{
    config::AppConfig,
    ethereum::ExtractedBlock,
    storage::{IngestionFailureRow, ProtocolContractRow, SyncStateRow},
};

#[derive(Debug, Deserialize, Row)]
struct StoredBlockHash {
    block_hash: String,
}

#[derive(Debug, Deserialize, Row)]
struct StoredCheckpoint {
    last_synced_block: u64,
    last_synced_block_hash: String,
}

#[derive(Clone)]
pub struct EthereumStore {
    client: Client,
    network_id: String,
    max_batch_rows: usize,
}

impl EthereumStore {
    pub fn new(config: &AppConfig) -> Self {
        Self {
            client: crate::db::database_client(config),
            network_id: config.eth_network_id.clone(),
            max_batch_rows: config.eth_ingestion_batch_max_rows,
        }
    }

    pub async fn checkpoint(&self) -> anyhow::Result<Option<(u64, String)>> {
        let checkpoint = self
            .client
            .query(
                r#"
                SELECT last_synced_block, last_synced_block_hash
                FROM sync_state
                WHERE network_id = ?
                ORDER BY updated_at DESC
                LIMIT 1
                "#,
            )
            .bind(&self.network_id)
            .fetch_optional::<StoredCheckpoint>()
            .await
            .context("failed to read Ethereum ingestion checkpoint")?;

        Ok(checkpoint.map(|row| (row.last_synced_block, row.last_synced_block_hash)))
    }

    pub async fn is_block_complete(&self, block_number: u64) -> anyhow::Result<bool> {
        Ok(self.stored_block_hash(block_number).await?.is_some())
    }

    pub async fn protocol_contracts(&self) -> anyhow::Result<Vec<ProtocolContractRow>> {
        self.client
            .query(
                r#"
                SELECT
                    network_id, contract_address, protocol, protocol_type, contract_role,
                    remote_network_id, remote_contract_address, decoder, source, confidence,
                    enabled, created_at_unix_ms
                FROM protocol_contract_registry FINAL
                WHERE network_id = ? AND enabled = 1
                "#,
            )
            .bind(&self.network_id)
            .fetch_all::<ProtocolContractRow>()
            .await
            .context("failed to load Ethereum protocol contract registry")
    }

    pub async fn register_protocol_contract(
        &self,
        contract: &ProtocolContractRow,
    ) -> anyhow::Result<()> {
        ensure!(
            contract.network_id == self.network_id,
            "protocol contract network {} does not match configured network {}",
            contract.network_id,
            self.network_id
        );
        insert_rows(
            &self.client,
            "protocol_contract_registry",
            std::slice::from_ref(contract),
            1,
        )
        .await
    }

    pub async fn persist_block(&self, extracted: &ExtractedBlock) -> anyhow::Result<()> {
        self.validate_chain_continuity(extracted).await?;

        insert_rows(
            &self.client,
            "transactions",
            &extracted.transactions,
            self.max_batch_rows,
        )
        .await?;
        insert_rows(
            &self.client,
            "evm_logs",
            &extracted.logs,
            self.max_batch_rows,
        )
        .await?;
        insert_rows(
            &self.client,
            "address_relationships",
            &extracted.relationships,
            self.max_batch_rows,
        )
        .await?;
        insert_rows(
            &self.client,
            "transaction_features",
            &extracted.transaction_features,
            self.max_batch_rows,
        )
        .await?;
        insert_rows(
            &self.client,
            "semantic_aml_events",
            &extracted.semantic_events,
            self.max_batch_rows,
        )
        .await?;
        insert_rows(
            &self.client,
            "token_metadata_discoveries",
            &extracted.token_discoveries,
            self.max_batch_rows,
        )
        .await?;
        insert_rows(
            &self.client,
            "token_metadata_jobs",
            &extracted.token_jobs,
            self.max_batch_rows,
        )
        .await?;

        // The completion marker is deliberately last. A failed partial write is replayable.
        insert_rows(
            &self.client,
            "ingested_blocks",
            std::slice::from_ref(&extracted.block),
            1,
        )
        .await?;

        let checkpoint = self.checkpoint().await?;
        if checkpoint
            .as_ref()
            .is_none_or(|(block_number, _)| extracted.block.block_number >= *block_number)
        {
            let row = SyncStateRow {
                network_id: extracted.block.network_id.clone(),
                last_synced_block: extracted.block.block_number,
                last_synced_block_hash: extracted.block.block_hash.clone(),
                updated_at_unix_ms: extracted.block.indexed_at_unix_ms,
            };
            insert_rows(&self.client, "sync_state", std::slice::from_ref(&row), 1).await?;
        }

        Ok(())
    }

    pub async fn record_failure(
        &self,
        block_number: u64,
        stage: &str,
        message: &str,
        attempt_count: u32,
        timestamp_unix_ms: u64,
    ) -> anyhow::Result<()> {
        let identity = format!("{}|{block_number}|{stage}", self.network_id);
        let row = IngestionFailureRow {
            failure_id: format!("{:x}", Sha256::digest(identity.as_bytes())),
            network_id: self.network_id.clone(),
            block_number,
            block_hash: String::new(),
            tx_hash: String::new(),
            stage: stage.to_string(),
            error_class: "rpc_or_decode".to_string(),
            error_message: message.to_string(),
            retryable: 1,
            attempt_count,
            status: "open".to_string(),
            first_failed_at_unix_ms: timestamp_unix_ms,
            last_failed_at_unix_ms: timestamp_unix_ms,
            resolved_at_unix_ms: 0,
        };
        insert_rows(
            &self.client,
            "ingestion_failures",
            std::slice::from_ref(&row),
            1,
        )
        .await
    }

    async fn validate_chain_continuity(&self, extracted: &ExtractedBlock) -> anyhow::Result<()> {
        let same_height = self.stored_block_hash(extracted.block.block_number).await?;
        if let Some(hash) = same_height {
            ensure!(
                hash == extracted.block.block_hash,
                "finalized block hash conflict at height {}: stored {}, received {}",
                extracted.block.block_number,
                hash,
                extracted.block.block_hash
            );
        }

        if extracted.block.block_number > 0 {
            if let Some(parent_hash) = self
                .stored_block_hash(extracted.block.block_number - 1)
                .await?
            {
                ensure!(
                    parent_hash == extracted.block.parent_hash,
                    "parent hash mismatch before finalized block {}: stored {}, received {}",
                    extracted.block.block_number,
                    parent_hash,
                    extracted.block.parent_hash
                );
            }
        }

        Ok(())
    }

    async fn stored_block_hash(&self, block_number: u64) -> anyhow::Result<Option<String>> {
        let row = self
            .client
            .query(
                r#"
                SELECT block_hash
                FROM ingested_blocks
                WHERE network_id = ?
                  AND block_number = ?
                  AND ingestion_status = 'complete'
                ORDER BY updated_at DESC
                LIMIT 1
                "#,
            )
            .bind(&self.network_id)
            .bind(block_number)
            .fetch_optional::<StoredBlockHash>()
            .await
            .with_context(|| format!("failed to inspect stored Ethereum block {block_number}"))?;
        Ok(row.map(|row| row.block_hash))
    }
}

async fn insert_rows<R>(
    client: &Client,
    table: &str,
    rows: &[R],
    max_batch_rows: usize,
) -> anyhow::Result<()>
where
    R: RowOwned + RowWrite,
{
    if rows.is_empty() {
        return Ok(());
    }

    for chunk in rows.chunks(max_batch_rows) {
        let mut insert = client
            .insert::<R>(table)
            .await
            .with_context(|| format!("failed to start ClickHouse insert into {table}"))?;
        for row in chunk {
            insert
                .write(row)
                .await
                .with_context(|| format!("failed to serialize row for {table}"))?;
        }
        insert
            .end()
            .await
            .with_context(|| format!("failed to commit ClickHouse insert into {table}"))?;
    }

    Ok(())
}
