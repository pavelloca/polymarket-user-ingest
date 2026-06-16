"""ClickHouse schema, normalization, and batched activity ingestion."""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from typing import Any

from .constants import (
    ACTIVITY_REWARD_TYPES,
    CLICKHOUSE_ACTIVITY_COLUMNS,
    CLICKHOUSE_INGEST_RUNS_COLUMNS,
    CLICKHOUSE_USERS_COLUMNS,
)
from .models import ClickHouseOptions, ProgressCallback, ResolvedUser, TimeWindow
from .utils import coerce_float, coerce_int, coerce_timestamp, emit, normalize_text

IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def quote_clickhouse_identifier(value: str) -> str:
    """Quote a safe ClickHouse identifier or reject an unsafe one."""
    if not IDENTIFIER_RE.match(value):
        raise ValueError(f"Invalid ClickHouse identifier: {value!r}")
    return f"`{value}`"


def normalize_activity_row(row: dict[str, Any], run_id: str) -> list[Any]:
    """Normalize one public `/activity` row into ClickHouse column order."""
    asset_raw = normalize_text(
        row.get("asset") or row.get("assetAddress") or row.get("asset_address")
    )
    return [
        run_id,
        normalize_text(row.get("proxyWallet")).lower(),
        coerce_timestamp(row.get("timestamp")) or 0,
        normalize_text(row.get("type")).upper(),
        coerce_float(row.get("size")),
        coerce_float(row.get("usdcSize")),
        normalize_text(row.get("transactionHash")),
        coerce_float(row.get("price")),
        coerce_int(row.get("asset")),
        normalize_text(row.get("side")).upper(),
        coerce_int(row.get("outcomeIndex"), default=-1),
        normalize_text(row.get("conditionId")),
        normalize_text(row.get("title")),
        normalize_text(row.get("slug")),
        normalize_text(row.get("eventSlug")),
        normalize_text(row.get("outcome")),
        asset_raw,
        json.dumps(row, ensure_ascii=False, separators=(",", ":")),
    ]


def activity_row_key(normalized: list[Any]) -> tuple[Any, ...]:
    """Build the in-run deduplication key for a normalized activity row."""
    return (
        normalized[1],
        normalized[2],
        normalized[3],
        normalized[6],
        normalized[11],
        normalized[8],
        normalized[16],
        normalized[9],
        normalized[10],
        normalized[4],
        normalized[5],
        normalized[7],
    )


def normalize_user_row(user: ResolvedUser, updated_at: datetime | None = None) -> list[Any]:
    """Normalize one resolved user for ClickHouse insertion."""
    return [
        user.proxy_wallet.lower(),
        user.display_name,
        user.requested,
        user.resolution,
        json.dumps(user.profile, ensure_ascii=False, separators=(",", ":")),
        updated_at or datetime.now(timezone.utc),
    ]


def normalize_run_status_row(
    *,
    run_id: str,
    user: ResolvedUser,
    window: TimeWindow,
    requested_user: str,
    status: str,
    started_at: datetime,
    finished_at: datetime | None,
    activity_rows: int,
    trade_rows: int,
    error: str,
) -> list[Any]:
    """Normalize one ingest run status row for ClickHouse insertion."""
    return [
        run_id,
        requested_user,
        user.proxy_wallet.lower(),
        user.display_name,
        window.start,
        window.end,
        started_at,
        status,
        activity_rows,
        trade_rows,
        finished_at or datetime.fromtimestamp(0, tz=timezone.utc),
        error,
    ]


def clickhouse_activity_table_sql(database: str, table: str) -> str:
    """Return the `activity` table DDL."""
    qualified_table = (
        f"{quote_clickhouse_identifier(database)}.{quote_clickhouse_identifier(table)}"
    )
    return f"""
CREATE TABLE IF NOT EXISTS {qualified_table}
(
    run_id UUID,
    proxy_wallet String CODEC(ZSTD(1)),
    ts DateTime('UTC') CODEC(DoubleDelta, ZSTD(1)),
    type LowCardinality(String),
    size Float64 CODEC(Gorilla, ZSTD(1)),
    usdc_size Float64 CODEC(Gorilla, ZSTD(1)),
    transaction_hash String CODEC(ZSTD(1)),
    price Float64 CODEC(Gorilla, ZSTD(1)),
    asset UInt256 CODEC(ZSTD(1)),
    side LowCardinality(String),
    outcome_index Int16,
    condition_id String CODEC(ZSTD(1)),
    title LowCardinality(String),
    market_slug LowCardinality(String),
    event_slug LowCardinality(String),
    outcome LowCardinality(String),
    asset_raw String CODEC(ZSTD(1)),
    payload_json String CODEC(ZSTD(3)),
    ingested_at DateTime('UTC') DEFAULT now() CODEC(DoubleDelta, ZSTD(1)),
    row_hash UInt64 MATERIALIZED cityHash64(
        proxy_wallet,
        ts,
        type,
        transaction_hash,
        condition_id,
        asset,
        asset_raw,
        side,
        outcome_index,
        size,
        usdc_size,
        price
    )
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(ts)
ORDER BY (proxy_wallet, type, ts, row_hash)
SETTINGS index_granularity = 8192
""".strip()


def clickhouse_activity_schema_migration_sql(database: str, table: str) -> list[str]:
    """Return additive migrations for columns added after the initial schema."""
    qualified_table = (
        f"{quote_clickhouse_identifier(database)}.{quote_clickhouse_identifier(table)}"
    )
    return [
        (
            f"ALTER TABLE {qualified_table} ADD COLUMN IF NOT EXISTS "
            "asset_raw String CODEC(ZSTD(1)) AFTER outcome"
        ),
        (
            f"ALTER TABLE {qualified_table} ADD COLUMN IF NOT EXISTS "
            "payload_json String CODEC(ZSTD(3)) AFTER asset_raw"
        ),
    ]


def clickhouse_users_table_sql(database: str) -> str:
    """Return the `users` table DDL."""
    qualified_table = f"{quote_clickhouse_identifier(database)}.`users`"
    return f"""
CREATE TABLE IF NOT EXISTS {qualified_table}
(
    proxy_wallet String CODEC(ZSTD(1)),
    display_name String CODEC(ZSTD(1)),
    requested String CODEC(ZSTD(1)),
    resolution LowCardinality(String),
    profile_json String CODEC(ZSTD(3)),
    updated_at DateTime('UTC') CODEC(DoubleDelta, ZSTD(1))
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY proxy_wallet
SETTINGS index_granularity = 8192
""".strip()


def clickhouse_ingest_runs_table_sql(database: str) -> str:
    """Return the `ingest_runs` table DDL."""
    qualified_table = f"{quote_clickhouse_identifier(database)}.`ingest_runs`"
    return f"""
CREATE TABLE IF NOT EXISTS {qualified_table}
(
    run_id UUID,
    requested_user String CODEC(ZSTD(1)),
    proxy_wallet String CODEC(ZSTD(1)),
    display_name String CODEC(ZSTD(1)),
    start_ts DateTime('UTC') CODEC(DoubleDelta, ZSTD(1)),
    end_ts DateTime('UTC') CODEC(DoubleDelta, ZSTD(1)),
    started_at DateTime('UTC') CODEC(DoubleDelta, ZSTD(1)),
    status LowCardinality(String),
    activity_rows UInt64,
    trade_rows UInt64,
    finished_at DateTime('UTC') CODEC(DoubleDelta, ZSTD(1)),
    error String CODEC(ZSTD(3)),
    updated_at DateTime('UTC') DEFAULT now() CODEC(DoubleDelta, ZSTD(1))
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY run_id
SETTINGS index_granularity = 8192
""".strip()


def clickhouse_trades_view_sql(database: str, table: str) -> str:
    """Return the convenience trades view DDL."""
    quoted_database = quote_clickhouse_identifier(database)
    quoted_table = quote_clickhouse_identifier(table)
    return f"""
CREATE VIEW IF NOT EXISTS {quoted_database}.`trades` AS
SELECT *
FROM {quoted_database}.{quoted_table}
WHERE type = 'TRADE'
""".strip()


def clickhouse_activity_rewards_view_sql(database: str, table: str) -> str:
    """Return the convenience reward and rebate activity view DDL."""
    quoted_database = quote_clickhouse_identifier(database)
    quoted_table = quote_clickhouse_identifier(table)
    reward_types = ", ".join(
        f"'{activity_type}'" for activity_type in sorted(ACTIVITY_REWARD_TYPES)
    )
    return f"""
CREATE VIEW IF NOT EXISTS {quoted_database}.`activity_rewards` AS
SELECT *
FROM {quoted_database}.{quoted_table}
WHERE type IN ({reward_types})
""".strip()


def clickhouse_maker_rebates_view_sql(database: str, table: str) -> str:
    """Return the convenience maker rebates view DDL."""
    quoted_database = quote_clickhouse_identifier(database)
    quoted_table = quote_clickhouse_identifier(table)
    return f"""
CREATE VIEW IF NOT EXISTS {quoted_database}.`maker_rebates` AS
SELECT *
FROM {quoted_database}.{quoted_table}
WHERE type = 'MAKER_REBATE'
""".strip()


class ClickHouseActivitySink:
    """Batching sink that writes normalized public activity into ClickHouse."""

    def __init__(
        self,
        *,
        client: Any,
        database: str,
        table: str,
        run_id: str,
        batch_size: int,
        create_schema: bool,
        insert_settings: dict[str, Any] | None = None,
        progress: ProgressCallback | None = None,
    ) -> None:
        if batch_size < 1:
            raise ValueError("ClickHouse batch size must be at least 1.")
        self.client = client
        self.database = database
        self.table = table
        self.run_id = run_id
        self.batch_size = batch_size
        self.insert_settings = insert_settings
        self.progress = progress
        self.buffer: list[list[Any]] = []
        self.seen_activity_keys: set[tuple[Any, ...]] = set()
        self.activity_rows = 0
        self.trade_rows = 0
        self.reward_rows = 0
        self.maker_rebate_rows = 0
        self.referral_reward_rows = 0
        self.duplicate_rows = 0
        self.insert_queries = 0

        if create_schema:
            self.create_schema()

    def create_schema(self) -> None:
        """Create required ClickHouse database objects and additive columns."""
        self.client.command(
            f"CREATE DATABASE IF NOT EXISTS {quote_clickhouse_identifier(self.database)}"
        )
        self.client.command(clickhouse_activity_table_sql(self.database, self.table))
        for migration_sql in clickhouse_activity_schema_migration_sql(self.database, self.table):
            self.client.command(migration_sql)
        self.client.command(clickhouse_users_table_sql(self.database))
        self.client.command(clickhouse_ingest_runs_table_sql(self.database))
        self.client.command(clickhouse_trades_view_sql(self.database, self.table))
        self.client.command(clickhouse_activity_rewards_view_sql(self.database, self.table))
        self.client.command(clickhouse_maker_rebates_view_sql(self.database, self.table))

    def write_user(self, user: ResolvedUser) -> None:
        """Insert or replace resolved user metadata."""
        self.client.insert(
            "users",
            [normalize_user_row(user)],
            column_names=CLICKHOUSE_USERS_COLUMNS,
            database=self.database,
            settings=self.insert_settings,
        )

    def write_run_status(
        self,
        *,
        user: ResolvedUser,
        window: TimeWindow,
        requested_user: str,
        status: str,
        started_at: datetime,
        finished_at: datetime | None,
        activity_rows: int,
        trade_rows: int,
        error: str,
    ) -> None:
        """Write one lifecycle status row for the current ingest run."""
        self.client.insert(
            "ingest_runs",
            [
                normalize_run_status_row(
                    run_id=self.run_id,
                    user=user,
                    window=window,
                    requested_user=requested_user,
                    status=status,
                    started_at=started_at,
                    finished_at=finished_at,
                    activity_rows=activity_rows,
                    trade_rows=trade_rows,
                    error=error,
                )
            ],
            column_names=CLICKHOUSE_INGEST_RUNS_COLUMNS,
            database=self.database,
            settings=self.insert_settings,
        )

    def write_activity(self, rows: list[dict[str, Any]]) -> None:
        """Normalize, deduplicate, buffer, and flush activity rows."""
        for row in rows:
            normalized = normalize_activity_row(row, self.run_id)
            key = activity_row_key(normalized)
            if key in self.seen_activity_keys:
                self.duplicate_rows += 1
                continue
            self.seen_activity_keys.add(key)
            self.buffer.append(normalized)
            self.activity_rows += 1
            if normalized[3] == "TRADE":
                self.trade_rows += 1
            if normalized[3] in ACTIVITY_REWARD_TYPES:
                self.reward_rows += 1
            if normalized[3] == "MAKER_REBATE":
                self.maker_rebate_rows += 1
            if normalized[3] == "REFERRAL_REWARD":
                self.referral_reward_rows += 1
            if len(self.buffer) >= self.batch_size:
                self.flush()

    def flush(self) -> None:
        """Flush the current activity buffer to ClickHouse."""
        if not self.buffer:
            return
        batch = self.buffer
        self.client.insert(
            self.table,
            batch,
            column_names=CLICKHOUSE_ACTIVITY_COLUMNS,
            database=self.database,
            settings=self.insert_settings,
        )
        self.insert_queries += 1
        emit(
            self.progress,
            (
                f"clickhouse: inserted rows={len(batch)} "
                f"total={self.activity_rows} inserts={self.insert_queries}"
            ),
        )
        self.buffer = []

    def close(self) -> None:
        """Flush any buffered activity rows."""
        self.flush()


def create_clickhouse_client(options: ClickHouseOptions) -> Any:
    """Create a `clickhouse-connect` client from configured options."""
    try:
        import clickhouse_connect
    except ImportError as exc:
        raise RuntimeError(
            "Install clickhouse-connect to use ClickHouse ingest: pip install clickhouse-connect"
        ) from exc

    if options.dsn:
        return clickhouse_connect.get_client(dsn=options.dsn, database=options.database)
    if not options.host:
        raise RuntimeError("ClickHouse host is required. Use --clickhouse-host or CLICKHOUSE_HOST.")
    return clickhouse_connect.get_client(
        host=options.host,
        port=options.port,
        username=options.username,
        password=options.password,
        database=options.database,
        secure=options.secure,
    )
