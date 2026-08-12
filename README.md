# Ethereum AML Platform

Standalone Ethereum ingestion service for the cross-chain AML platform. It
stores finalized Ethereum evidence in ClickHouse using network-qualified IDs and
a canonical value-transfer relationship table.

## Current status

Phase 2 is implemented and validated against Ethereum mainnet through an
external Ankr RPC provider:

- Historical finalized block ingestion with `range`.
- Continuous finalized ingestion with `follow`.
- Safe replay of already-complete blocks.
- Native external ETH transfers.
- ERC-20 transfers, mint, and burn events.
- ERC-721 transfers, mint, and burn events.
- Validator withdrawals.
- Raw transactions, calldata, receipts, and EVM logs for future decoders.
- Canonical `address_relationships` fund-flow edges.
- Durable ClickHouse checkpoint, block-completion marker, and failure records.
- Bounded RPC retries and provider throttling.

The configured Ankr endpoint does not authorize `trace_block` or
`debug_traceBlockByNumber`. Therefore internal EVM transfers are not fabricated
or silently treated as complete: every ingested block records
`trace_data_complete = 0`. Receipt/log coverage is recorded independently as
`receipt_data_complete = 1`.

## Configuration

Copy `.env.example` to `.env` and provide the real RPC URL and ClickHouse
credentials. The service reads process environment variables first and then the
local `.env` file. `.env` is excluded from Git and from the Docker build context.

Important variables:

- `ETH_RPC_URL`: Ethereum JSON-RPC endpoint.
- `ETH_EXPECTED_CHAIN_ID`: expected chain ID; mainnet is `1`.
- `ETH_START_BLOCK`: first block used by `follow` when no checkpoint exists.
- `ETH_FINALITY_TAG`: keep `finalized` for canonical AML evidence.
- `ETH_RPC_PROVIDER`: provider name stored with ingestion state.
- `ETH_REQUEST_DELAY_MS`: delay between block requests.
- `CLICKHOUSE_DB_ETH`: defaults to the isolated `ethereum_aml` database.

## Docker prerequisites

The current Windows host cannot complete the Rust TLS handshake with Ankr, while
the Linux container can. Run ingestion through Docker on this machine.

The compose file joins the existing external network named `blockchain-net`, and
expects the ClickHouse container to be reachable as `clickhouse` on port `8123`.

```powershell
cd D:\Sarbazi\dockerizd_eth_code\app
docker compose up -d clickhouse

cd D:\Sarbazi\dockerizd_ethereum
docker compose build ethereum_ingestor
```

## Initialize ClickHouse

```powershell
docker compose run --rm --entrypoint ethereum_init_schema ethereum_ingestor
```

Migrations are immutable and checksummed. Add a new migration for every schema
change; never edit a migration that has already been applied.

## Probe the provider

```powershell
docker compose run --rm ethereum_ingestor probe
```

The probe validates the expected chain ID, client identity, latest and finalized
heads, receipt availability, and trace-method availability. It does not write
blockchain data.

## Historical ingestion

Use an inclusive finalized block range:

```powershell
docker compose run --rm ethereum_ingestor range --from-block 25736898 --to-block 25736900
```

An already-complete block is skipped before any RPC fetch. A requested block
above the current finalized head is rejected.

## Continuous ingestion

Run a bounded test:

```powershell
docker compose run --rm ethereum_ingestor follow --max-blocks 10
```

Run the persistent service:

```powershell
docker compose up -d ethereum_ingestor
docker compose logs -f ethereum_ingestor
```

`follow` resumes from the durable ClickHouse checkpoint. With no checkpoint it
starts at `ETH_START_BLOCK`, unless `--start-block` is supplied.

## Validate the code

```powershell
cargo fmt --check
cargo test --all-targets
cargo check --all-targets
```

## Data ownership

ClickHouse is the source of truth. `ethereum_aml.address_relationships` is the
canonical high-volume value-transfer fact. Raw EVM logs and transaction calldata
are compressed and retained because future protocol and bridge decoders must be
re-runnable without fetching the same historical blocks again.

The database is deliberately isolated from the legacy `eth_db` prototype.
Startup rejects incompatible table contracts without deleting or rewriting
existing evidence.

## Next phases

- Add internal transfers using a trace-capable provider or the future local Reth
  node.
- Add ERC-1155 extraction.
- Decode swaps, bridges, mixers, and other semantic AML events.
- Enrich token metadata and curated entity labels.
- Project canonical relationships into Neo4j.
- Build wallet investigation, path search, exposure, and cross-chain APIs/UI.
