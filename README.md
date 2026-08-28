# Ethereum AML Platform

Standalone Ethereum network service for the multi-network AML platform. It owns
its ClickHouse warehouse, Neo4j projection, ingestion process, investigation API,
and analyst UI. The service uses the same operational contract as the TRON stack
while keeping data and ports isolated.

## Architecture

```text
Ethereum RPC / future local Reth
              |
              v
      ethereum-ingestion
              |
              v
  ClickHouse ethereum_aml  <---- source of truth
              |
              v
        ethereum-api
          |       |
          |       +---- wallet fingerprint, asset flows, evidence
          |
          +------------> Neo4j Wallet/TRANSFER projection
                              |
                              +---- source-to-target paths, maximum 10 hops
```

ClickHouse remains authoritative. Neo4j is a query projection and can be rebuilt
from `address_relationships_canonical`; it is not a second blockchain warehouse.

## Current capabilities

- Finalized historical and continuous block ingestion.
- Durable ClickHouse checkpoint and replay-safe completion markers.
- Raw transactions, calldata, receipts, and EVM logs.
- Native ETH, ERC-20, ERC-721, mint, burn, and validator-withdrawal edges.
- Canonical network-qualified `address_relationships` money-flow facts.
- Unified wallet investigation API and UI.
- Behavioral fingerprint, counterparties, asset-flow aggregates, and coverage.
- On-demand ClickHouse-to-Neo4j wallet and transfer projection.
- Source-to-target path discovery up to 10 hops.
- AI risk output deliberately disabled until a trained calibrated model exists.

Internal EVM transfers require a trace-capable RPC or the future local Reth node.
The current external provider records `trace_data_complete = 0` instead of
pretending that internal-transfer evidence is complete.

## First Docker start

```powershell
cd D:\Sarbazi\dockerizd_ethereum
Copy-Item .env.example .env
```

Set `ETH_RPC_URL`, `CLICKHOUSE_PASSWORD`, and `NEO4J_PASSWORD` in `.env`, then:

```powershell
docker compose up -d --build
docker compose ps
```

Schema migrations run automatically through the one-shot `ethereum-schema`
service. No manual `cargo run --bin ethereum_init_schema` command is needed.

## Endpoints and ports

| Component | Host address |
|---|---|
| Analyst UI and API | `http://127.0.0.1:5001` |
| API readiness | `http://127.0.0.1:5001/ready` |
| ClickHouse HTTP | `127.0.0.1:28123` |
| ClickHouse native | `127.0.0.1:29000` |
| Neo4j Browser | `http://127.0.0.1:28474` |
| Neo4j Bolt | `127.0.0.1:27687` |

Container-internal ports remain the standard `8123`, `9000`, and `7687`.
Only the host mappings are changed so Ethereum can run beside TRON.

## Investigation APIs

```http
GET /api/ethereum/wallet/{address}/investigation?limit=750
GET /api/ethereum/wallet/{source}/paths/{target}?max_hops=6&direction=outbound
GET /status
GET /health
GET /ready
```

`max_hops` is clamped to `1..10`. Path expansion and total edge counts also have
hard safety limits to keep a high-degree wallet from exhausting the API process.

## Ingestion operations

Probe the configured RPC without writing blockchain data:

```powershell
docker compose run --rm ethereum-ingestion ethereum_ingestor probe
```

Ingest a finalized inclusive range:

```powershell
docker compose run --rm ethereum-ingestion ethereum_ingestor range --from-block 25736898 --to-block 25736900
```

The persistent `ethereum-ingestion` service runs `follow` and resumes from the
ClickHouse checkpoint. Inspect it with:

```powershell
docker compose logs -f ethereum-ingestion
```

## Data lifecycle

Named volumes preserve both databases:

```powershell
docker compose down
```

Do not add `--volumes` unless the Ethereum ClickHouse and Neo4j data should be
deleted intentionally.

## Validation

```powershell
cargo fmt --all -- --check
cargo test --all-targets
docker compose config --quiet
```

## Remaining AML parity work

1. Ingest internal EVM transfers from a trace-capable local Reth node.
2. Add complete ERC-1155 transfer extraction.
3. Populate `transaction_features` and `semantic_aml_events` with versioned swap,
   bridge, mixer, and liquidity decoders.
4. Add token metadata worker and curated entity-label ingestion.
5. Add clustering, exposure propagation, and explainable evidence paths.
6. Train and calibrate the Ethereum risk model after labeled feature history is
   available.

These capabilities should be added as evidence producers before adding new
warehouse tables. Empty speculative schema expansion is intentionally avoided.
