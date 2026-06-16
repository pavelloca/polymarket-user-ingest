"""Shared constants for Polymarket API pagination and ClickHouse schemas."""

import re

ADDRESS_RE = re.compile(r"^0x[a-fA-F0-9]{40}$")
GAMMA_API_BASE = "https://gamma-api.polymarket.com"
DATA_API_BASE = "https://data-api.polymarket.com"
CLOB_API_BASE = "https://clob.polymarket.com"
DEFAULT_USER_AGENT = "polymarket-user-ingest/0.1.0"

ACTIVITY_PAGE_SIZE = 500
# The public docs allow larger offsets, but historical /activity currently rejects
# high offsets in practice. Keep this conservative and advance with timestamp cursors.
ACTIVITY_MAX_OFFSET = 3000
POSITIONS_PAGE_SIZE = 500
POSITIONS_MAX_OFFSET = 200000
CLOSED_POSITIONS_PAGE_SIZE = 50
CLOSED_POSITIONS_MAX_OFFSET = 200000
ACTIVITY_REWARD_TYPES = {"REWARD", "MAKER_REBATE", "REFERRAL_REWARD"}

CLICKHOUSE_ACTIVITY_COLUMNS = [
    "run_id",
    "proxy_wallet",
    "ts",
    "type",
    "size",
    "usdc_size",
    "transaction_hash",
    "price",
    "asset",
    "side",
    "outcome_index",
    "condition_id",
    "title",
    "market_slug",
    "event_slug",
    "outcome",
    "asset_raw",
    "payload_json",
]

CLICKHOUSE_USERS_COLUMNS = [
    "proxy_wallet",
    "display_name",
    "requested",
    "resolution",
    "profile_json",
    "updated_at",
]

CLICKHOUSE_INGEST_RUNS_COLUMNS = [
    "run_id",
    "requested_user",
    "proxy_wallet",
    "display_name",
    "start_ts",
    "end_ts",
    "started_at",
    "status",
    "activity_rows",
    "trade_rows",
    "finished_at",
    "error",
]
