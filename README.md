# zeNitH-BE

[![ci](https://github.com/hyperionez/zeNitH-BE/actions/workflows/ci.yml/badge.svg)](https://github.com/hyperionez/zeNitH-BE/actions/workflows/ci.yml)
![Rust 1.100](https://img.shields.io/badge/rust-1.100-orange)
![License: MIT](https://img.shields.io/badge/license-MIT-blue)

The Rust core of **zeNitH**, a desktop crypto portfolio ledger whose history can be proven to have never been altered.

zeNitH records every transaction as an append-only event, rebuilds balances and PnL from scratch with a deterministic replay, and seals the history with a keccak256 hash chain and Merkle proofs. On top of that ledger it provides risk analytics, exchange reconciliation, and an LLM assistant that can read the ledger but never writes to it on its own.

This repository holds the domain logic, use cases, adapters, database migrations, and the shared data contract (`spec/`) that every other zeNitH implementation must match byte for byte.

## Contents

- [Features](#features)
- [Architecture](#architecture)
- [Bookkeeping rules](#bookkeeping-rules)
- [Hashing specification](#hashing-specification)
- [Getting started](#getting-started)
- [Configuration](#configuration)
- [Command-line tools](#command-line-tools)
- [Backup and restore](#backup-and-restore)
- [Testing and quality gates](#testing-and-quality-gates)
- [Security model](#security-model)
- [Roadmap](#roadmap)
- [Related repositories](#related-repositories)
- [License](#license)

## Features

### Tamper-evident ledger
- **Append-only events.** Deposits, withdrawals, buys, sells, swaps, airdrops, realized gains and losses. No `UPDATE` or `DELETE`: the database rejects them, and corrections are made with a `REVERSAL` event followed by the correct event.
- **Deterministic replay.** `replay(events) -> state` is a pure function. Cash, positions, cost basis, and realized PnL are always recomputed from the full history, with exact decimal arithmetic and half-even rounding to 8 decimals.
- **Hash chain and Merkle proofs.** Each event gets a salted leaf hash and a chain hash that locks every earlier event. Batches reduce to a positional Merkle root, and a single record can be proven to belong to a batch without revealing any other record.
- **Versioned hashing.** Hash v1 and v2 coexist in one unbroken chain. Old events are never re-hashed.
- **Event preview.** Every new event or reversal can be previewed against a trial replay before it is written.

### Portfolio analytics
- Summary: cash, contributed capital, realized and unrealized PnL, positions with average cost, and a ledger integrity line (event count, head, chain hash, verification result).
- Allocation versus target weights, drift, and a rebalance plan.
- Forward-looking risk from current weights and each asset's price history: annualized return and volatility, max drawdown, Sharpe, Sortino, Calmar, historical VaR and CVaR, beta, correlation, Jensen's alpha, tracking error, information and Treynor ratios, risk contributions, diversification ratio, Herfindahl index, and effective position count.
- Historical performance: time-weighted return of the real portfolio, return attribution, and coverage reporting for missing prices.
- Correlation matrix, per-asset market statistics, stress tests, and allocation backtests.
- Values that cannot be computed are returned as undefined with a reason instead of a misleading number.

### Market data
- Hourly prices from Binance klines with a CoinGecko fallback, stored in `prices_1h`, plus asset categories from CoinGecko.
- RSS news feeds (HTTPS only).

### Exchange reconciliation
- Read-only Bybit client with request signing. Fills, sync cursors, and wallet balance snapshots are stored and matched against the ledger.
- Differences become correction **proposals** that the user approves or rejects in the app. Nothing reaches the ledger without approval.

### LLM assistant and MCP server
- The assistant answers questions about the portfolio through read-only tools: `get_summary`, `get_positions`, `get_events`, `get_risk_report`, `simulate_rebalance`, `get_reconciliation_diff`, and `search_knowledge`. The only write tool, `propose_events`, creates proposals that still need user approval.
- The LLM never does arithmetic. Every number comes from the Rust use cases, and answers cite their sources.
- Intent-based answer cache, prompt caching, and per-call telemetry (`llm_calls`).
- `ledger-mcp` exposes the same tools to any MCP client, with a read-only mode.
- `search_knowledge` retrieves passages from the owner's own notes through the RAG service in `zeNitH-ML`, with an `as_of` filter so answers about the past never use notes written later.

### Operations
- Encrypted backups (Argon2id + AES-256-GCM) with rotation, and a restore tool that rebuilds into a fresh database and re-verifies the chain.
- Demo mode with a synthetic dataset, so the app can be shown without real data.
- Least-privilege database roles: a runtime role, an ML role limited to `rag_*` tables, and a separate role for RAG evaluation.

## Architecture

```
Desktop app (zeNitH-FE, Tauri)
└── Rust crates from this repository
    ├── domain       ledger-core, ledger-hash, analytics        pure, no I/O
    ├── application  ledger-app: use cases and ports (traits)
    └── adapters     Postgres, prices, exchanges, Gemini, news, ml-worker, secrets

Local Docker (infra/compose.yaml)
├── db         PostgreSQL 18 + pgvector + pg_search
└── ml-worker  Python service from zeNitH-ML (profile "ml")
```

Ports and adapters: use cases depend only on traits (`LedgerStore`, `PriceStore`, `PriceSource`, `Clock`, `SaltSource`, `KnowledgeSearch`, and others). Every port has an in-memory implementation, so use cases are tested without a database or network.

```
crates/
  ledger-core/        replay, validation, average-cost rules
  ledger-hash/        canonical payload, keccak256, hash chain, Merkle root and proofs
  analytics/          return and risk statistics
  ledger-app/         use cases, ports, assistant, tools, reconciliation, risk, performance
  adapter-postgres/   stores and migrations
  adapter-prices/     Binance and CoinGecko prices, asset categories
  adapter-exchanges/  Bybit read-only client
  adapter-gemini/     LLM client
  adapter-news/       RSS feeds
  adapter-mlworker/   knowledge search client for ml-worker (loopback only)
  adapter-secrets/    OS credential store
  backup/             encrypted backup files and rotation
bins/
  ledger-migrate/     apply migrations
  ledger-import/      import events
  ledger-mcp/         MCP server
  ledger-restore/     restore a backup into a new database
  ledger-price-purge/ delete wrong hourly prices for one asset and date range
infra/                compose, database image, roles and grants
spec/                 data contract: fixtures, test vectors, schemas, ADRs
```

## Bookkeeping rules

Average cost, with USDT as cash. A position stores `(quantity, cost)`, not an average price. USD values are rounded half-even to 8 decimals, once per value, from the exact result.

| Event | Cash | Capital | Position | Realized PnL |
|---|---|---|---|---|
| DEPOSIT | + amount | + amount | | |
| WITHDRAW | − amount | − amount | | |
| BUY | − (amount + fee) | | + qty, + amount | − fee |
| SELL | + (amount − fee) | | − qty, − released cost | + amount − released cost − fee |
| LOSS | − amount | | | − amount |
| PROFIT | + amount | | | + amount |
| FIAT_BUY | | + (amount + fee) | + qty, + amount | − fee |
| FIAT_SELL | | − (amount − fee) | − qty, − released cost | + amount − released cost − fee |
| AIRDROP | | | + qty, + amount | + amount |
| COIN_LOSS | | | − qty, − released cost | − released cost |
| SWAP | | | − qty `asset`, − released cost; + `to_quantity` `to_asset`, + (amount − fee) | + amount − released cost − fee |
| REVERSAL | the target event is treated as if it never happened | | | |

`amount = quantity × price_usd` for every event that touches a position, except SWAP, which exchanges coin for coin at market value `amount` with `0 ≤ fee < amount`. Released cost = `cost × qty_out / qty_held`. The following invariant always holds exactly:

```
cash + sum of position costs = contributed capital + realized PnL
```

## Hashing specification

```
leaf_hash_n  = keccak256(0x00 || salt_n || canonical_payload_n)
chain_hash_0 = 32 zero bytes
chain_hash_n = keccak256(chain_hash_{n-1} || leaf_hash_n)
node         = keccak256(0x01 || left || right)
```

- Canonical payload: UTF-8 JSON, sorted keys, no whitespace, non-ASCII not escaped, empty fields written as `null`. Timestamps are UTC `YYYY-MM-DDTHH:MM:SS.ffffffZ`; decimals are fixed-scale strings without `-0`.
- A random 32-byte salt per record keeps record contents unguessable from their hash.
- Positional Merkle tree; an odd node is promoted unchanged, never duplicated. A proof is a list of sibling hashes plus a direction bitmask.
- v2 adds `to_asset` and `to_quantity` for SWAP. v1 and v2 events chain together without a reset, and each row is verified with its own version.

The test vectors in `spec/test-vectors/` must be reproduced byte for byte by every implementation: Rust (this repository, the source of truth), Python (`zeNitH-ML`), TypeScript (`zeNitH-FE`), and Solidity.

## Getting started

### Prerequisites
- Rust 1.100 (pinned in `rust-toolchain.toml`)
- Docker with Compose, for PostgreSQL and the optional ml-worker

### Build and test

```sh
cargo build --workspace
cargo test --workspace
```

Database tests run when `DATABASE_URL` is set:

```sh
cp infra/.env.example infra/.env
docker compose -f infra/compose.yaml --env-file infra/.env up -d
DATABASE_URL=postgres://<user>:<password>@localhost:5432/<db> cargo test --workspace
```

The database image is built from `infra/postgres/Dockerfile`: `pgvector/pgvector:pg18` plus a pinned, checksum-verified `pg_search` (BM25) extension. After the Dockerfile changes, rebuild with `docker compose ... up -d --build db`; the data volume is kept.

### Database roles

```sh
psql -f infra/roles.sql <db>                                   # once
psql -v DBNAME=<db> -f infra/grants.sql <db>                   # after every migration
psql -v ml_password=<password> -f infra/ml-roles.sql <db>      # once, for ml-worker
psql -v DBNAME=<db> -f infra/ml-grants.sql <db>                # after every migration
```

### ml-worker (optional)

```sh
docker compose -f infra/compose.yaml --env-file infra/.env --profile ml up -d
```

## Configuration

Settings live in `infra/.env` (template: `infra/.env.example`). Secrets such as database passwords and API keys are kept in the operating system's credential store by the desktop app, never in the repository.

| Variable | Purpose |
|---|---|
| `DATABASE_URL` | PostgreSQL connection for tools and tests |
| `ML_WORKER_URL` | ml-worker address, loopback only (default `http://127.0.0.1:8765`) |
| `ML_TAG` | ml-worker image tag |
| `ML_POSTGRES_PASSWORD` | password of the `ledger_ml` role |
| `ML_GEMINI_API_KEY` | Gemini key for RAG context prefixes; use a separate key with its own usage limit |
| `RAG_LLM_BILLING_TIER` | `free` or `paid` |
| `RAG_DATABASE_CLASS` | `real` or `demo` |
| `RAG_ALLOW_FREE_TIER_ON_REAL` | explicit opt-in to send knowledge documents to the Gemini free tier on the real ledger (default `false`) |
| `KNOWLEDGE_DIR` | folder of knowledge documents, mounted read-only |

## Command-line tools

| Command | Description |
|---|---|
| `cargo run -p ledger-migrate` | apply database migrations |
| `cargo run -p ledger-import` | import events |
| `cargo run -p ledger-mcp` | run the MCP server (read-only mode available) |
| `cargo run -p ledger-restore -- <file.zbk>` | restore a backup into a new database |
| `cargo run -p ledger-price-purge -- --asset BTC --from ... --to ... [--yes]` | delete wrong hourly prices for whole UTC days (dry run without `--yes`) |

## Backup and restore

- Files named `zenith-backup-YYYYMMDDTHHMMSSZ.zbk` are written to a folder of the user's choice. A backup is created automatically when the app opens and the newest one is older than 24 hours; the 30 newest are kept.
- Contents are encrypted with AES-256-GCM using a key derived from a passphrase (at least 12 characters, NFC-normalized) with Argon2id. The header is authenticated too. A lost passphrase means the backup cannot be opened.
- Backups are created only from a chain that passes verification, and the chain is verified again on restore.
- `ledger-restore` never writes to the active database. It creates `ledger_restore_<suffix>`, runs migrations, copies events and settings, then re-verifies the chain, event count, and head. If any step fails, the new database is dropped.

## Testing and quality gates

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

CI runs these gates against a PostgreSQL + pg_search container with `REQUIRE_DB=1`, plus `cargo deny` (advisories, licenses, bans, sources) and Gitleaks. The test suite includes property tests, differential tests against the Python oracle fixtures, and dedicated `*_security.rs` suites for abuse and business-logic cases.

## Security model

What is guaranteed:
- An anchored record cannot be changed, deleted, inserted, or reordered without detection.
- A single record can be verified without revealing any other record.

What is not guaranteed:
- That a transaction itself is correct. That is the job of reconciliation.
- Protection for records that have not been anchored yet.
- Recovery of data from the chain, which stores hashes only.

Other measures: least-privilege database roles, loopback-only ml-worker, read-only exchange keys, secrets in the OS credential store, and an LLM that can only propose changes.

## Roadmap

- **On-chain anchoring.** A `LedgerAnchor` contract on HyperEVM testnet, a scheduler that anchors batches, `verify_record` proof packages, and a static verification page.
- **Risk models.** Volatility forecasts (EWMA, GARCH, HAR), calibrated VaR, regimes, and anomalies from `zeNitH-ML`, with forecasts anchored before their validity window starts.
- **Packaging.** Windows installer and release automation.

## Related repositories

| Repository | Contents |
|---|---|
| `zeNitH-BE` (this one) | Rust domain, use cases, adapters, migrations, data contract |
| [`zeNitH-FE`](https://github.com/hyperionez/zeNitH-FE) | Tauri + React desktop app |
| [`zeNitH-ML`](https://github.com/hyperionez/zeNitH-ML) | Python oracle, test vector generator, ml-worker, RAG |

## License

Released under the [MIT License](LICENSE).
