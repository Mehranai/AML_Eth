use std::{
    str::FromStr,
    time::{SystemTime, UNIX_EPOCH},
};

use alloy::primitives::Address;
use clap::{Parser, Subcommand};
use ethereum_aml::{
    config::AppConfig,
    db::initialize_ethereum_schema,
    domain::NetworkId,
    ethereum::{IngestionService, probe_node},
    init_tracing,
    storage::{EthereumStore, ProtocolContractRow},
};

#[derive(Debug, Parser)]
#[command(
    name = "ethereum_ingestor",
    about = "Canonical finalized Ethereum ingestion for the AML warehouse"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Verify provider, chain identity, finality, and ingestion capabilities.
    Probe,
    /// Ingest an explicit inclusive finalized block range.
    Range {
        #[arg(long)]
        from_block: u64,
        #[arg(long)]
        to_block: u64,
    },
    /// Continue from the checkpoint and follow the finalized chain.
    Follow {
        /// Override the checkpoint/start block for this run.
        #[arg(long)]
        start_block: Option<u64>,
        /// Stop after this many blocks; omit to run continuously.
        #[arg(long)]
        max_blocks: Option<u64>,
    },
    /// Register or update a curated protocol contract used by semantic decoders.
    RegisterProtocol {
        #[arg(long)]
        contract_address: String,
        #[arg(long)]
        protocol: String,
        #[arg(long, value_parser = ["bridge", "dex"])]
        protocol_type: String,
        #[arg(long)]
        contract_role: String,
        #[arg(long, default_value = "")]
        remote_network_id: String,
        #[arg(long, default_value = "")]
        remote_contract_address: String,
        #[arg(long)]
        decoder: String,
        #[arg(long)]
        source: String,
        #[arg(long, default_value_t = 1.0)]
        confidence: f32,
        #[arg(long, default_value_t = false)]
        disabled: bool,
    },
    /// Print active protocol contracts from ClickHouse.
    ListProtocols,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();
    let cli = Cli::parse();
    let config = AppConfig::from_env()?;

    match cli.command.unwrap_or(Command::Probe) {
        Command::Probe => {
            let status = probe_node(&config).await?;
            println!("{}", serde_json::to_string_pretty(&status)?);
        }
        Command::Range {
            from_block,
            to_block,
        } => {
            initialize_ethereum_schema(&config).await?;
            let service = IngestionService::connect(config).await?;
            let report = service.ingest_range(from_block, to_block).await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Command::Follow {
            start_block,
            max_blocks,
        } => {
            initialize_ethereum_schema(&config).await?;
            let service = IngestionService::connect(config).await?;
            let report = service.follow_finalized(start_block, max_blocks).await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Command::RegisterProtocol {
            contract_address,
            protocol,
            protocol_type,
            contract_role,
            remote_network_id,
            remote_contract_address,
            decoder,
            source,
            confidence,
            disabled,
        } => {
            anyhow::ensure!(
                (0.0..=1.0).contains(&confidence),
                "confidence must be 0..=1"
            );
            anyhow::ensure!(
                protocol_type != "bridge" || !remote_network_id.is_empty(),
                "bridge contracts require --remote-network-id"
            );
            anyhow::ensure!(
                !protocol.trim().is_empty()
                    && !contract_role.trim().is_empty()
                    && !source.trim().is_empty(),
                "protocol, contract-role, and source must not be empty"
            );
            anyhow::ensure!(
                matches!(
                    (protocol_type.as_str(), decoder.as_str()),
                    ("bridge", "op_standard_bridge_v1") | ("dex", "swap_event_v1")
                ),
                "unsupported protocol decoder {decoder} for {protocol_type}"
            );
            if !remote_network_id.is_empty() {
                NetworkId::from_str(&remote_network_id)?;
            }
            let contract_address = Address::from_str(&contract_address)?;
            let remote_contract_address = if remote_contract_address.is_empty() {
                String::new()
            } else {
                format!("{:#x}", Address::from_str(&remote_contract_address)?)
            };
            initialize_ethereum_schema(&config).await?;
            let store = EthereumStore::new(&config);
            let row = ProtocolContractRow {
                network_id: config.eth_network_id.clone(),
                contract_address: format!("{contract_address:#x}"),
                protocol,
                protocol_type,
                contract_role,
                remote_network_id,
                remote_contract_address,
                decoder,
                source,
                confidence,
                enabled: u8::from(!disabled),
                created_at_unix_ms: unix_time_millis()?,
            };
            store.register_protocol_contract(&row).await?;
            println!("{}", serde_json::to_string_pretty(&row)?);
        }
        Command::ListProtocols => {
            initialize_ethereum_schema(&config).await?;
            let rows = EthereumStore::new(&config).protocol_contracts().await?;
            println!("{}", serde_json::to_string_pretty(&rows)?);
        }
    }

    Ok(())
}

fn unix_time_millis() -> anyhow::Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()?)
}
