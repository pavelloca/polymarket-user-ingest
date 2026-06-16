<p align="center">
  <img src="assets/banner.png" alt="Polymarket User Ingest banner" width="100%">
</p>

# Polymarket User Ingest

Stream public Polymarket user activity into ClickHouse with reliable pagination,
deduplication, run tracking, and reward/rebate visibility.

This project is built for analysts and data engineers who want a local or cloud
ClickHouse dataset of public Polymarket user activity without using private keys,
wallet signatures, or authenticated trading APIs.

> This project is not affiliated with, endorsed by, or sponsored by Polymarket.
> Polymarket is a trademark of its respective owner.

## Highlights

- Public-data only by default: no private keys or CLOB credentials required.
- ClickHouse-first ingestion with batched inserts and run status tracking.
- Timestamp-windowed `/activity` pagination that works around offset caps.
- Parallel page fetching inside each activity window.
- Boundary deduplication for dense user histories and rerun-safe storage.
- Date-bounded legacy `closed_positions` exports use local timestamp filtering
  because the upstream endpoint has no `start/end` parameters.
- First-class `REWARD`, `MAKER_REBATE`, and `REFERRAL_REWARD` activity rows.
- Raw activity payload preservation in `payload_json`.
- Legacy JSON file export for debugging and migration.
- CSV export is opt-in, not duplicated by default.

## Table of Contents

- [Quick Start](#quick-start)
- [Installation](#installation)
- [Usage](#usage)
- [ClickHouse Schema](#clickhouse-schema)
- [Rewards and Rebates](#rewards-and-rebates)
- [Pagination Strategy](#pagination-strategy)
- [File Export](#file-export)
- [Configuration](#configuration)
- [Useful Queries](#useful-queries)
- [Development](#development)
- [Project Layout](#project-layout)
- [Limitations](#limitations)
- [License](#license)

## Quick Start

Start ClickHouse:

```bash
docker compose up -d
```

Install the package in editable mode:

```bash
pip install -e .
```

Ingest one user:

```bash
export CLICKHOUSE_HOST=localhost
export CLICKHOUSE_PORT=8123
export CLICKHOUSE_USER=default
export CLICKHOUSE_PASSWORD=''

polymarket-user-ingest coldmath \
  --start-date 2026-05-25 \
  --end-date 2026-05-26
```

The command prints the generated `run_id`. Use it to inspect exactly what was
written by that run.

## Installation

Runtime install:

```bash
pip install -e .
```

Development install:

```bash
pip install -e ".[dev]"
```

The project requires Python 3.10 or newer.

## Usage

The console command is:

```bash
polymarket-user-ingest <wallet-or-name> [options]
```

Examples:

```bash
polymarket-user-ingest 0x6ec6340ba864d8ffd64a9c0d57e3e149bf19698b
```

```bash
polymarket-user-ingest k7rnnnw \
  --start-date 2026-06-15 \
  --end-date 2026-06-16 \
  --activity-workers 8
```

```bash
polymarket-user-ingest coldmath \
  --clickhouse-host localhost \
  --clickhouse-port 8123 \
  --clickhouse-database polymarket \
  --clickhouse-table activity \
  --clickhouse-batch-size 50000
```

The compatibility entrypoint is equivalent:

```bash
python3 parse_user.py coldmath
```

### Common options

| Option | Default | Description |
| --- | --- | --- |
| `--start-date` | Unix epoch | Inclusive UTC start bound. Accepts `YYYY-MM-DD` or ISO-8601. |
| `--end-date` | current UTC time | Inclusive UTC end bound. Accepts `YYYY-MM-DD` or ISO-8601. |
| `--sink` | `clickhouse` | Storage sink: `clickhouse`, `files`, or `both`. |
| `--activity-workers` | `8` | Concurrent `/activity` offset pages per wave. |
| `--clickhouse-batch-size` | `50000` | Rows per ClickHouse insert batch. |
| `--clickhouse-sync-inserts` | disabled | Disable ClickHouse async insert settings. |
| `--no-clickhouse-create-schema` | disabled | Skip database/table/view creation. |
| `--quiet` | disabled | Suppress progress logs. |

## ClickHouse Schema

The command creates shared tables in one database. It does not create one table
per user.

| Object | Type | Purpose |
| --- | --- | --- |
| `polymarket.users` | table | Latest resolved profile metadata per proxy wallet. |
| `polymarket.ingest_runs` | table | Run lifecycle rows: `running`, `success`, `partial`, `failed`. |
| `polymarket.activity` | table | One typed fact row per public `/activity` event. |
| `polymarket.trades` | view | `activity` rows where `type = 'TRADE'`. |
| `polymarket.activity_rewards` | view | `REWARD`, `MAKER_REBATE`, and `REFERRAL_REWARD` rows. |
| `polymarket.maker_rebates` | view | `activity` rows where `type = 'MAKER_REBATE'`. |

Important `activity` columns:

| Column | Description |
| --- | --- |
| `run_id` | UUID for the parser run that inserted the row. |
| `proxy_wallet` | Lowercase Polymarket proxy wallet. |
| `ts` | Activity timestamp in UTC. |
| `type` | Public activity type such as `TRADE`, `REWARD`, or `MAKER_REBATE`. |
| `size` | Activity size as reported by the Data API. |
| `usdc_size` | USDC-denominated amount as reported by the Data API. |
| `transaction_hash` | On-chain transaction hash when present. |
| `condition_id` | Market condition ID when present. Reward rows may be empty. |
| `asset` | Numeric token ID when present. |
| `asset_raw` | Raw asset value preserved from the API row. |
| `payload_json` | Full original `/activity` row as compact JSON. |

Relationships:

```text
activity.proxy_wallet -> users.proxy_wallet
activity.run_id       -> ingest_runs.run_id
```

## Rewards and Rebates

Polymarket's public `/activity` endpoint returns reward and rebate rows. The
parser stores them in normal ClickHouse ingest.

For example, a user activity feed can contain:

```text
type = MAKER_REBATE
type = REWARD
```

Query them directly:

```sql
SELECT
    ts,
    type,
    usdc_size,
    transaction_hash
FROM polymarket.activity_rewards
WHERE proxy_wallet = lower('0x6ec6340ba864d8ffd64a9c0d57e3e149bf19698b')
ORDER BY ts DESC
LIMIT 20;
```

Maker rebates only:

```sql
SELECT
    ts,
    usdc_size,
    transaction_hash
FROM polymarket.maker_rebates
WHERE proxy_wallet = lower('0x6ec6340ba864d8ffd64a9c0d57e3e149bf19698b')
ORDER BY ts DESC;
```

The separate public CLOB endpoint `/rebates/current` is used only by legacy file
export for bounded date windows. Detailed per-market liquidity reward earnings,
reward percentages, and market reward configuration live behind CLOB
`/rewards/user*` endpoints and require L2 API authentication. They are not part
of the default public-data parser.

## Pagination Strategy

The public Data API uses offset pagination for `/activity`. Large users can hit
offset limits. This parser avoids repeatedly reading the same prefix by using
timestamp cursor windows:

1. Fetch `/activity` ordered by timestamp ascending.
2. Fetch offset pages in parallel waves inside the current time window.
3. If the endpoint reaches the offset cap, flush the rows already returned.
4. Advance the next window from the latest returned timestamp.
5. Deduplicate boundary rows before inserting into ClickHouse.

This is intentionally conservative. It favors complete, resumable ingestion over
fragile shortcuts.

## File Export

ClickHouse is the default and recommended sink:

```bash
polymarket-user-ingest <wallet-or-name>
```

Legacy JSON export is available for debugging:

```bash
polymarket-user-ingest <wallet-or-name> --sink files
```

Legacy output is written to:

```text
output/<resolved-user>/<timestamp>/
```

CSV is opt-in because it duplicates the same rows and loses type information for
nested fields:

```bash
polymarket-user-ingest <wallet-or-name> --sink files --csv
```

Dual-write is available during migration:

```bash
polymarket-user-ingest <wallet-or-name> --sink both
```

Date-bounded file export caveat:

- `activity` is historical and uses `start/end`.
- `closed_positions` is paged by timestamp descending and filtered locally,
  because the Data API endpoint has no `start/end` parameters.
- `positions` is a current snapshot at parse time, not a historical snapshot for
  the requested date window.

## Configuration

ClickHouse settings can be provided by flags or environment variables.

| Environment variable | CLI flag |
| --- | --- |
| `CLICKHOUSE_DSN` | `--clickhouse-dsn` |
| `CLICKHOUSE_HOST` | `--clickhouse-host` |
| `CLICKHOUSE_PORT` | `--clickhouse-port` |
| `CLICKHOUSE_USER` | `--clickhouse-user` |
| `CLICKHOUSE_PASSWORD` | `--clickhouse-password` |
| `CLICKHOUSE_DATABASE` | `--clickhouse-database` |
| `CLICKHOUSE_TABLE` | `--clickhouse-table` |
| `CLICKHOUSE_SECURE` | `--clickhouse-secure` |
| `CLICKHOUSE_BATCH_SIZE` | `--clickhouse-batch-size` |
| `ACTIVITY_WORKERS` | `--activity-workers` |

For ClickHouse Cloud:

```bash
export CLICKHOUSE_HOST='<host>'
export CLICKHOUSE_PORT=8443
export CLICKHOUSE_SECURE=1
export CLICKHOUSE_USER='<user>'
export CLICKHOUSE_PASSWORD='<password>'
```

You can also use a DSN:

```bash
export CLICKHOUSE_DSN='https://user:password@host:8443/polymarket'
```

## Useful Queries

Latest runs:

```sql
SELECT
    requested_user,
    display_name,
    status,
    activity_rows,
    trade_rows,
    started_at,
    finished_at,
    error
FROM polymarket.ingest_runs FINAL
ORDER BY started_at DESC
LIMIT 20;
```

Activity breakdown for a run:

```sql
SELECT
    type,
    count() AS rows,
    sum(usdc_size) AS usdc_size
FROM polymarket.activity
WHERE run_id = toUUID('00000000-0000-0000-0000-000000000000')
GROUP BY type
ORDER BY rows DESC;
```

Predictions-style count by user:

```sql
SELECT
    proxy_wallet,
    count() AS activity_rows,
    countIf(type = 'TRADE') AS trade_rows,
    uniqExactIf(condition_id, condition_id != '') AS predictions,
    min(ts) AS first_seen,
    max(ts) AS last_seen
FROM polymarket.activity
GROUP BY proxy_wallet
ORDER BY activity_rows DESC;
```

Table sizes:

```sql
SELECT
    table,
    sum(rows) AS rows,
    formatReadableSize(sum(bytes_on_disk)) AS disk
FROM system.parts
WHERE active AND database = 'polymarket'
GROUP BY table
ORDER BY table;
```

Use `FINAL` on `polymarket.activity` only when you explicitly need ClickHouse to
collapse `ReplacingMergeTree` duplicates immediately after reruns. It is more
expensive on large scans.

## Development

Install development dependencies:

```bash
pip install -e ".[dev]"
```

Run tests:

```bash
python3 -m unittest discover
```

Run targeted tests:

```bash
python3 -m unittest tests.test_clickhouse_sink tests.test_polymarket_cursor
```

Run linting when `ruff` is installed:

```bash
ruff check .
ruff format --check .
```

Start local ClickHouse:

```bash
docker compose up -d
```

Stop local ClickHouse while keeping data:

```bash
docker compose down
```

Delete local ClickHouse data:

```bash
docker compose down -v
```

Do not run `docker compose down -v` unless you intentionally want to delete the
local database volume.

## Project Layout

```text
polymarket_user_ingest/
  cli.py          command-line interface and environment parsing
  pipeline.py     resolve -> fetch -> sink orchestration
  polymarket.py   public Polymarket API client and pagination/windowing
  clickhouse.py   schema, row normalization, batched inserts
  files.py        legacy JSON/CSV writer
  models.py       dataclasses and shared types
  utils.py        time, coercion, logging, and formatting helpers

tests/
  test_cli.py
  test_clickhouse_sink.py
  test_pipeline_status.py
  test_polymarket_cursor.py
```

## Limitations

- This project does not place orders, cancel orders, bridge funds, or trade.
- CLOB `/rewards/user*` liquidity reward detail requires L2 auth and is not
  implemented in the public default parser.
- Proxy rotation is not implemented.
- `/positions` is current-state data, not historical data.
- `/closed-positions` has no server-side date filters; bounded file exports page
  and filter locally, which can still hit the public offset cap for very old
  windows on very active users.
- Extremely dense activity inside a single second can still stress timestamp
  cursoring, because the public endpoint is offset-based.

## License

MIT. See [LICENSE](LICENSE).
