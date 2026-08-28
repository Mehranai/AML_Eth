use std::{collections::HashMap, env, fs, path::Path, str::FromStr, sync::OnceLock};

use anyhow::{Context, ensure};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinalityTag {
    Finalized,
    Safe,
}

impl FinalityTag {
    fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "finalized" => Some(Self::Finalized),
            "safe" => Some(Self::Safe),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub eth_rpc_url: String,
    pub eth_expected_chain_id: u64,
    pub eth_network_id: String,
    pub eth_start_block: u64,
    pub eth_finality_tag: FinalityTag,
    pub eth_poll_interval_seconds: u64,
    pub eth_ingestion_batch_max_rows: usize,
    pub eth_rpc_provider: String,
    pub eth_rpc_max_retries: u32,
    pub eth_rpc_retry_base_delay_ms: u64,
    pub eth_request_delay_ms: u64,
    pub clickhouse_url: String,
    pub clickhouse_user: String,
    pub clickhouse_password: String,
    pub clickhouse_database: String,
    pub neo4j_uri: String,
    pub neo4j_username: String,
    pub neo4j_password: String,
    pub ethereum_api_addr: String,
    pub eth_graph_max_edges: usize,
    pub rpc_timeout_seconds: u64,
}

impl AppConfig {
    pub fn from_env() -> anyhow::Result<Self> {
        let config = Self {
            eth_rpc_url: env_string("ETH_RPC_URL", "http://127.0.0.1:8545"),
            eth_expected_chain_id: env_parse("ETH_EXPECTED_CHAIN_ID", 1_u64)?,
            eth_network_id: env_string("ETH_NETWORK_ID", "eip155:1"),
            eth_start_block: env_parse("ETH_START_BLOCK", 0_u64)?,
            eth_finality_tag: env_optional("ETH_FINALITY_TAG")
                .as_deref()
                .and_then(FinalityTag::parse)
                .unwrap_or(FinalityTag::Finalized),
            eth_poll_interval_seconds: env_parse("ETH_POLL_INTERVAL_SECONDS", 12_u64)?,
            eth_ingestion_batch_max_rows: env_parse("ETH_INGESTION_BATCH_MAX_ROWS", 10_000_usize)?,
            eth_rpc_provider: env_string("ETH_RPC_PROVIDER", "custom"),
            eth_rpc_max_retries: env_parse("ETH_RPC_MAX_RETRIES", 5_u32)?,
            eth_rpc_retry_base_delay_ms: env_parse("ETH_RPC_RETRY_BASE_DELAY_MS", 500_u64)?,
            eth_request_delay_ms: env_parse("ETH_REQUEST_DELAY_MS", 100_u64)?,
            clickhouse_url: env_string("CLICKHOUSE_URL", "http://127.0.0.1:8123"),
            clickhouse_user: env_string("CLICKHOUSE_USER", "default"),
            clickhouse_password: env_string("CLICKHOUSE_PASSWORD", ""),
            clickhouse_database: env_string("CLICKHOUSE_DB_ETH", "ethereum_aml"),
            neo4j_uri: env_string("NEO4J_URI", "127.0.0.1:7687"),
            neo4j_username: env_string("NEO4J_USERNAME", "neo4j"),
            neo4j_password: env_string("NEO4J_PASSWORD", ""),
            ethereum_api_addr: env_string("ETHEREUM_API_ADDR", "127.0.0.1:5001"),
            eth_graph_max_edges: env_parse("ETH_GRAPH_MAX_EDGES", 20_000_usize)?,
            rpc_timeout_seconds: env_parse("RPC_TIMEOUT_SECONDS", 120_u64)?,
        };

        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> anyhow::Result<()> {
        ensure!(
            self.eth_expected_chain_id > 0,
            "ETH_EXPECTED_CHAIN_ID must be positive"
        );
        ensure!(
            self.eth_network_id == format!("eip155:{}", self.eth_expected_chain_id),
            "ETH_NETWORK_ID must match ETH_EXPECTED_CHAIN_ID"
        );
        ensure!(
            self.eth_ingestion_batch_max_rows > 0,
            "ETH_INGESTION_BATCH_MAX_ROWS must be positive"
        );
        ensure!(
            self.eth_rpc_max_retries > 0,
            "ETH_RPC_MAX_RETRIES must be positive"
        );
        ensure!(
            !self.eth_rpc_provider.trim().is_empty(),
            "ETH_RPC_PROVIDER must not be empty"
        );
        ensure!(
            is_safe_clickhouse_identifier(&self.clickhouse_database),
            "CLICKHOUSE_DB_ETH contains an unsafe identifier"
        );
        ensure!(
            self.eth_graph_max_edges > 0,
            "ETH_GRAPH_MAX_EDGES must be positive"
        );
        ensure!(
            !self.ethereum_api_addr.trim().is_empty(),
            "ETHEREUM_API_ADDR must not be empty"
        );

        Ok(())
    }
}

fn is_safe_clickhouse_identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .chars()
            .all(|character| character == '_' || character.is_ascii_alphanumeric())
}

fn env_string(key: &str, default: &str) -> String {
    env_optional(key).unwrap_or_else(|| default.to_string())
}

fn env_parse<T>(key: &str, default: T) -> anyhow::Result<T>
where
    T: FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match env_optional(key) {
        Some(value) => value
            .parse::<T>()
            .with_context(|| format!("invalid value for {key}")),
        None => Ok(default),
    }
}

fn env_optional(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .or_else(|| local_env().get(key).cloned())
}

fn local_env() -> &'static HashMap<String, String> {
    static LOCAL_ENV: OnceLock<HashMap<String, String>> = OnceLock::new();

    LOCAL_ENV.get_or_init(|| {
        Path::new(".env")
            .is_file()
            .then(|| fs::read_to_string(".env").ok())
            .flatten()
            .map(|contents| parse_env_file(&contents))
            .unwrap_or_default()
    })
}

fn parse_env_file(contents: &str) -> HashMap<String, String> {
    contents
        .lines()
        .filter_map(|line| {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                return None;
            }

            let line = line.strip_prefix("export ").unwrap_or(line).trim();
            let (key, raw_value) = line.split_once('=')?;
            let key = key.trim();
            if !is_safe_clickhouse_identifier(key) {
                return None;
            }

            let raw_value = raw_value.trim();
            let value = if raw_value.len() >= 2
                && ((raw_value.starts_with('"') && raw_value.ends_with('"'))
                    || (raw_value.starts_with('\'') && raw_value.ends_with('\'')))
            {
                raw_value[1..raw_value.len() - 1].to_string()
            } else {
                raw_value.to_string()
            };

            Some((key.to_string(), value))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{is_safe_clickhouse_identifier, parse_env_file};

    #[test]
    fn parses_local_env_values() {
        let parsed = parse_env_file(
            r#"
            ETH_RPC_URL="http://127.0.0.1:8545"
            export CLICKHOUSE_DB_ETH='eth_db'
            INVALID-KEY=ignored
            "#,
        );

        assert_eq!(
            parsed.get("ETH_RPC_URL").map(String::as_str),
            Some("http://127.0.0.1:8545")
        );
        assert_eq!(
            parsed.get("CLICKHOUSE_DB_ETH").map(String::as_str),
            Some("eth_db")
        );
        assert!(!parsed.contains_key("INVALID-KEY"));
    }

    #[test]
    fn validates_clickhouse_identifiers() {
        assert!(is_safe_clickhouse_identifier("eth_db"));
        assert!(!is_safe_clickhouse_identifier(
            "eth_db; DROP DATABASE eth_db"
        ));
    }
}
