"""Command-line interface for Polymarket user activity ingestion."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from .models import ClickHouseOptions
from .pipeline import parse_user_data
from .utils import log_progress


def env_bool(name: str, default: bool = False) -> bool:
    """Read a permissive boolean value from an environment variable."""
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def env_int(name: str, default: int = 0) -> int:
    """Read an integer value from an environment variable with a safe fallback."""
    value = os.environ.get(name)
    if value in (None, ""):
        return default
    try:
        return int(value)
    except ValueError:
        return default


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line argument parser."""
    parser = argparse.ArgumentParser(
        description="Stream public Polymarket user activity to ClickHouse."
    )
    parser.add_argument("user", help="Polymarket wallet address or profile-like name.")
    parser.add_argument(
        "--output-root",
        default=str(Path(__file__).resolve().parent.parent / "output"),
        help="Legacy files output root. Used only with --sink files or --sink both.",
    )
    parser.add_argument(
        "--start-date",
        help="Inclusive UTC start bound: YYYY-MM-DD or ISO-8601, e.g. 2026-04-20T12:00:00Z.",
    )
    parser.add_argument(
        "--end-date",
        help="Inclusive UTC end bound: YYYY-MM-DD or ISO-8601, e.g. 2026-04-22.",
    )
    parser.add_argument(
        "--no-events",
        action="store_true",
        help="Skip event metadata enrichment in legacy file mode.",
    )
    parser.add_argument(
        "--accounting-snapshot",
        action="store_true",
        help="Download accounting snapshot ZIP in legacy file mode.",
    )
    parser.add_argument(
        "--raw-only",
        action="store_true",
        help=(
            "Deprecated compatibility flag. Legacy file mode now writes JSON only "
            "unless --csv is passed."
        ),
    )
    parser.add_argument(
        "--csv",
        action="store_true",
        help="In legacy file mode, also write CSV table exports. Default is JSON only.",
    )
    parser.add_argument(
        "--sink",
        choices=("clickhouse", "files", "both"),
        default="clickhouse",
        help=(
            "Storage sink. clickhouse streams only activity and writes no local output; "
            "files is the legacy JSON/CSV export; both does both. Default: clickhouse."
        ),
    )
    parser.add_argument(
        "--clickhouse-dsn",
        default=os.environ.get("CLICKHOUSE_DSN"),
        help="ClickHouse DSN. Defaults to CLICKHOUSE_DSN.",
    )
    parser.add_argument(
        "--clickhouse-host",
        default=os.environ.get("CLICKHOUSE_HOST"),
        help="ClickHouse host. Defaults to CLICKHOUSE_HOST.",
    )
    parser.add_argument(
        "--clickhouse-port",
        type=int,
        default=env_int("CLICKHOUSE_PORT", 0),
        help="ClickHouse port. Defaults to CLICKHOUSE_PORT or the driver default.",
    )
    parser.add_argument(
        "--clickhouse-user",
        default=os.environ.get("CLICKHOUSE_USER", "default"),
        help="ClickHouse user. Defaults to CLICKHOUSE_USER or default.",
    )
    parser.add_argument(
        "--clickhouse-password",
        default=os.environ.get("CLICKHOUSE_PASSWORD", ""),
        help="ClickHouse password. Defaults to CLICKHOUSE_PASSWORD.",
    )
    parser.add_argument(
        "--clickhouse-database",
        default=os.environ.get("CLICKHOUSE_DATABASE", "polymarket"),
        help="ClickHouse database. Defaults to CLICKHOUSE_DATABASE or polymarket.",
    )
    parser.add_argument(
        "--clickhouse-table",
        default=os.environ.get("CLICKHOUSE_TABLE", "activity"),
        help="ClickHouse activity table. Defaults to CLICKHOUSE_TABLE or activity.",
    )
    parser.add_argument(
        "--clickhouse-secure",
        action="store_true",
        default=env_bool("CLICKHOUSE_SECURE", False),
        help="Use TLS for ClickHouse. Defaults to CLICKHOUSE_SECURE.",
    )
    parser.add_argument(
        "--clickhouse-batch-size",
        type=int,
        default=env_int("CLICKHOUSE_BATCH_SIZE", 50000),
        help="Rows per ClickHouse insert batch. Default: 50000.",
    )
    parser.add_argument(
        "--no-clickhouse-create-schema",
        action="store_true",
        help="Do not create ClickHouse database/table/view before inserting.",
    )
    parser.add_argument(
        "--clickhouse-sync-inserts",
        action="store_true",
        help="Disable async_insert settings and use normal synchronous inserts.",
    )
    parser.add_argument(
        "--event-workers",
        type=int,
        default=8,
        help="Concurrent workers for legacy event metadata. Default: 8.",
    )
    parser.add_argument(
        "--closed-positions",
        choices=("auto", "local-filter", "skip"),
        default="auto",
        help=(
            "Legacy closed positions mode. auto/local-filter pages /closed-positions "
            "and filters locally because the API has no start/end parameters; "
            "skip disables it. Default: auto."
        ),
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=60,
        help="HTTP timeout in seconds. Default: 60.",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=5,
        help="HTTP retries for timeout/rate-limit/server errors. Default: 5.",
    )
    parser.add_argument(
        "--activity-workers",
        type=int,
        default=env_int("ACTIVITY_WORKERS", 8),
        help="Concurrent /activity offset pages per wave. Default: 8.",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Suppress progress logs.",
    )
    return parser


def build_clickhouse_options(args: argparse.Namespace) -> ClickHouseOptions | None:
    """Translate parsed CLI arguments into ClickHouse sink options."""
    if args.sink not in {"clickhouse", "both"}:
        return None
    return ClickHouseOptions(
        dsn=args.clickhouse_dsn,
        host=args.clickhouse_host,
        port=args.clickhouse_port,
        username=args.clickhouse_user,
        password=args.clickhouse_password,
        database=args.clickhouse_database,
        table=args.clickhouse_table,
        secure=args.clickhouse_secure,
        batch_size=args.clickhouse_batch_size,
        create_schema=not args.no_clickhouse_create_schema,
        async_insert=not args.clickhouse_sync_inserts,
    )


def main(argv: list[str] | None = None) -> int:
    """Run the CLI and return a process exit code."""
    cli = build_parser()
    args = cli.parse_args(argv)
    if args.csv and args.raw_only:
        cli.error("--csv and --raw-only cannot be used together.")
    try:
        summary = parse_user_data(
            args.user,
            output_root=Path(args.output_root),
            start_date=args.start_date,
            end_date=args.end_date,
            include_events=not args.no_events,
            include_snapshot=args.accounting_snapshot,
            raw_only=not args.csv,
            sink_mode=args.sink,
            clickhouse_options=build_clickhouse_options(args),
            event_workers=args.event_workers,
            closed_positions_mode=args.closed_positions,
            timeout=args.timeout,
            retries=args.retries,
            progress=None if args.quiet else log_progress,
            activity_workers=args.activity_workers,
        )
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        return 130
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(summary.display_target)
    return 0
