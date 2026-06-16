"""End-to-end orchestration for resolving, fetching, and storing user data."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .clickhouse import ClickHouseActivitySink, create_clickhouse_client
from .constants import ACTIVITY_REWARD_TYPES
from .files import (
    append_jsonl,
    atomic_write_bytes,
    prepare_output_dirs,
    write_json,
    write_rows_dataset,
)
from .models import (
    ActivityCheckpoint,
    ClickHouseOptions,
    PaginatedResult,
    ProgressCallback,
    RunSummary,
)
from .polymarket import PolymarketUserParser
from .utils import emit, format_timestamp, format_window, parse_time_window

MAX_REBATE_DAYS = 31


def now_slug() -> str:
    """Return a UTC timestamp suitable for legacy export directory names."""
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def make_activity_checkpoint(
    *,
    progress: ProgressCallback | None,
    raw_dir: Path | None = None,
    clickhouse_sink: ClickHouseActivitySink | None = None,
) -> ActivityCheckpoint:
    """Build a checkpoint callback that writes each completed activity window."""
    jsonl_path = raw_dir / "_partial_activity.jsonl" if raw_dir is not None else None
    windows_path = raw_dir / "_partial_activity_windows.json" if raw_dir is not None else None
    completed_windows: list[dict[str, Any]] = []

    def checkpoint(start_timestamp: int, end_timestamp: int, result: PaginatedResult) -> None:
        if clickhouse_sink is not None:
            clickhouse_sink.write_activity(result.rows)
        if jsonl_path is not None:
            append_jsonl(jsonl_path, result.rows)
        completed_windows.append(
            {
                "start": format_timestamp(start_timestamp),
                "end": format_timestamp(end_timestamp),
                "start_timestamp": start_timestamp,
                "end_timestamp": end_timestamp,
                "rows": len(result.rows),
                "pages": result.pages,
                "truncated": result.truncated,
            }
        )
        if windows_path is not None:
            write_json(windows_path, completed_windows)
        emit(
            progress,
            (
                f"checkpoint: activity rows={len(result.rows)} "
                f"window={format_window(start_timestamp, end_timestamp)}"
            ),
        )

    return checkpoint


def unique_event_slugs(*row_groups: list[dict[str, Any]]) -> list[str]:
    """Collect unique event slugs from one or more API row groups."""
    slugs: set[str] = set()
    for rows in row_groups:
        for row in rows:
            slug = row.get("eventSlug")
            if slug:
                slugs.add(str(slug))
    return sorted(slugs)


def dates_in_window(start: datetime, end: datetime) -> list[str]:
    """Return ISO dates covered by an inclusive datetime window."""
    current = start.date()
    last = end.date()
    dates = []
    while current <= last:
        dates.append(current.isoformat())
        current += timedelta(days=1)
    return dates


def rebate_dates_for_window(
    *,
    start_date: str | None,
    end_date: str | None,
    start: datetime,
    end: datetime,
) -> tuple[list[str], dict[str, Any]]:
    """Determine which dates are safe to query with `/rebates/current`."""
    if start_date is None or end_date is None:
        return [], {
            "skipped": True,
            "reason": (
                "Skipped for unbounded runs; pass both --start-date and --end-date "
                "to fetch rebates."
            ),
            "max_days": MAX_REBATE_DAYS,
        }
    dates = dates_in_window(start, end)
    if len(dates) > MAX_REBATE_DAYS:
        return [], {
            "skipped": True,
            "reason": (
                f"Skipped because rebate window has {len(dates)} days; "
                f"max supported is {MAX_REBATE_DAYS}."
            ),
            "max_days": MAX_REBATE_DAYS,
        }
    return dates, {
        "skipped": False,
        "reason": "",
        "max_days": MAX_REBATE_DAYS,
    }


def create_activity_sink(
    options: ClickHouseOptions,
    *,
    run_id: str,
    progress: ProgressCallback | None,
) -> ClickHouseActivitySink:
    """Create a configured ClickHouse activity sink for one run."""
    clickhouse_client = create_clickhouse_client(options)
    insert_settings = (
        None if not options.async_insert else {"async_insert": 1, "wait_for_async_insert": 1}
    )
    return ClickHouseActivitySink(
        client=clickhouse_client,
        database=options.database,
        table=options.table,
        run_id=run_id,
        batch_size=options.batch_size,
        create_schema=options.create_schema,
        insert_settings=insert_settings,
        progress=progress,
    )


def parse_user_data(
    user: str,
    *,
    output_root: Path,
    start_date: str | None,
    end_date: str | None,
    include_events: bool,
    include_snapshot: bool,
    raw_only: bool,
    sink_mode: str,
    clickhouse_options: ClickHouseOptions | None,
    event_workers: int,
    closed_positions_mode: str,
    timeout: int,
    retries: int,
    progress: ProgressCallback | None,
    activity_workers: int = 8,
) -> RunSummary:
    """Run the complete user ingestion pipeline."""
    if sink_mode not in {"clickhouse", "files", "both"}:
        raise ValueError(f"Unsupported sink mode: {sink_mode}")

    window = parse_time_window(start_date, end_date)
    window_is_bounded = start_date is not None or end_date is not None
    parser = PolymarketUserParser(
        timeout=timeout, retries=retries, activity_workers=activity_workers
    )
    write_files = sink_mode in {"files", "both"}
    write_clickhouse = sink_mode in {"clickhouse", "both"}
    run_id = str(uuid.uuid4())
    run_slug = now_slug()
    run_started_at = datetime.now(timezone.utc)

    emit(progress, f"resolve: {user}")
    resolved = parser.resolve_user(user)
    emit(progress, f"resolve: {resolved.display_name} -> {resolved.proxy_wallet}")
    emit(progress, f"run_id: {run_id}")
    emit(progress, f"window: {format_window(window.start_timestamp, window.end_timestamp)}")

    raw_dir: Path | None = None
    table_dir: Path | None = None
    run_dir: Path | None = None
    if write_files:
        dirs = prepare_output_dirs(output_root, resolved, run_slug)
        run_dir = dirs["run_dir"]
        raw_dir = dirs["raw_dir"]
        table_dir = dirs["table_dir"]
        emit(progress, f"output: {run_dir}")
        write_json(raw_dir / "window.json", window.to_dict())
        write_json(raw_dir / "resolved_user.json", resolved.to_dict())
        write_json(raw_dir / "profile.json", resolved.profile)
        write_json(raw_dir / "search_candidates.json", resolved.candidates)

    clickhouse_sink: ClickHouseActivitySink | None = None
    if write_clickhouse:
        if clickhouse_options is None:
            raise RuntimeError(
                "ClickHouse options are required when sink mode includes clickhouse."
            )
        clickhouse_sink = create_activity_sink(clickhouse_options, run_id=run_id, progress=progress)
        clickhouse_sink.write_user(resolved)
        clickhouse_sink.write_run_status(
            user=resolved,
            window=window,
            requested_user=user,
            status="running",
            started_at=run_started_at,
            finished_at=None,
            activity_rows=0,
            trade_rows=0,
            error="",
        )
        emit(
            progress,
            (
                f"clickhouse: sink={clickhouse_options.database}.{clickhouse_options.table} "
                f"batch_size={clickhouse_options.batch_size} run_id={run_id}"
            ),
        )

    def mark_clickhouse_terminal_status(status: str, error: str) -> None:
        if clickhouse_sink is None:
            return
        try:
            clickhouse_sink.close()
            clickhouse_sink.write_run_status(
                user=resolved,
                window=window,
                requested_user=user,
                status=status,
                started_at=run_started_at,
                finished_at=datetime.now(timezone.utc),
                activity_rows=clickhouse_sink.activity_rows,
                trade_rows=clickhouse_sink.trade_rows,
                error=error,
            )
            emit(progress, f"clickhouse: marked run {status}")
        except Exception as status_error:
            emit(progress, f"clickhouse: failed to mark run {status}: {status_error}")

    emit(progress, "activity: start")
    activity_checkpoint = make_activity_checkpoint(
        progress=progress,
        raw_dir=raw_dir,
        clickhouse_sink=clickhouse_sink,
    )
    try:
        activity = parser.fetch_activity_history(
            resolved.proxy_wallet,
            start_timestamp=window.start_timestamp,
            end_timestamp=window.end_timestamp,
            progress=progress,
            checkpoint=activity_checkpoint,
            keep_rows=write_files,
        )
    except KeyboardInterrupt:
        mark_clickhouse_terminal_status("partial", "interrupted")
        raise
    except Exception as exc:
        mark_clickhouse_terminal_status("failed", str(exc))
        raise
    if clickhouse_sink is not None:
        clickhouse_sink.close()

    if write_files:
        assert raw_dir is not None
        assert table_dir is not None
        write_rows_dataset(
            name="activity",
            rows=activity.rows,
            raw_dir=raw_dir,
            table_dir=table_dir,
            raw_only=raw_only,
            progress=progress,
        )

        trades = parser.derive_trade_rows(activity.rows)
        activity_rewards = parser.derive_activity_reward_rows(activity.rows)
        maker_rebate_activity = parser.derive_activity_rows_by_type(activity.rows, {"MAKER_REBATE"})
        referral_reward_activity = parser.derive_activity_rows_by_type(
            activity.rows, {"REFERRAL_REWARD"}
        )
        write_rows_dataset(
            name="trades",
            rows=trades,
            raw_dir=raw_dir,
            table_dir=table_dir,
            raw_only=raw_only,
            progress=progress,
        )

        emit(progress, "positions: start")
        positions = parser.fetch_positions(resolved.proxy_wallet, progress)
        positions_note = (
            "Current positions snapshot at parse time. /positions has no historical "
            "start/end parameters, so this is not filtered to the requested date window."
        )
        write_rows_dataset(
            name="positions",
            rows=positions.rows,
            raw_dir=raw_dir,
            table_dir=table_dir,
            raw_only=raw_only,
            progress=progress,
        )
    else:
        trades = []
        activity_rewards = []
        maker_rebate_activity = []
        referral_reward_activity = []
        positions = PaginatedResult(rows=[], truncated=False, pages=0, windows=0)
        positions_note = "Skipped in clickhouse-only sink mode."
        emit(progress, "positions: skipped in clickhouse-only sink mode")

    closed_positions_skipped = False
    closed_positions_note = ""
    if not write_files:
        closed_positions_skipped = True
        closed_positions = PaginatedResult(rows=[], truncated=False, pages=0, windows=0)
        closed_positions_note = (
            "Skipped in clickhouse-only sink mode; activity is the stored fact table."
        )
        emit(progress, f"closed_positions: skipped. {closed_positions_note}")
    elif closed_positions_mode == "skip":
        closed_positions_skipped = True
        closed_positions = PaginatedResult(rows=[], truncated=False, pages=0, windows=0)
        closed_positions_note = "Skipped by --closed-positions skip."
        emit(progress, f"closed_positions: skipped. {closed_positions_note}")
    else:
        closed_positions_window = format_window(window.start_timestamp, window.end_timestamp)
        if window_is_bounded:
            closed_positions_note = (
                "Fetched from /closed-positions and filtered locally because the endpoint "
                "does not support start/end parameters."
            )
        else:
            closed_positions_note = "Fetched from /closed-positions without a date bound."
        emit(
            progress,
            f"closed_positions: start window={closed_positions_window}",
        )
        closed_positions = parser.fetch_closed_positions(
            resolved.proxy_wallet,
            start_timestamp=window.start_timestamp,
            end_timestamp=window.end_timestamp,
            progress=progress,
        )
    if write_files:
        assert raw_dir is not None
        assert table_dir is not None
        write_rows_dataset(
            name="closed_positions",
            rows=closed_positions.rows,
            raw_dir=raw_dir,
            table_dir=table_dir,
            raw_only=raw_only,
            progress=progress,
        )

    events: dict[str, dict[str, Any]] = {}
    event_errors: dict[str, str] = {}
    rebates_current: list[dict[str, Any]] = []
    rebate_errors: dict[str, str] = {}
    rebate_dates, rebates_status = rebate_dates_for_window(
        start_date=start_date,
        end_date=end_date,
        start=window.start,
        end=window.end,
    )
    rewards_status = {
        "skipped": False,
        "reason": (
            "Public reward/rebate activity rows are stored from /activity in normal ingest. "
            "Detailed per-market liquidity reward earnings/config require CLOB L2 auth headers."
        ),
        "activity_types": sorted(ACTIVITY_REWARD_TYPES),
        "activity_source": "data-api/activity",
        "detailed_rewards_source": "clob/rewards/user*",
        "detailed_rewards_requires_auth": True,
    }
    if write_files:
        assert raw_dir is not None
        emit(progress, "account_overview: start")
        account_overview = parser.fetch_account_overview(resolved.proxy_wallet)
        write_json(raw_dir / "account_overview.json", account_overview)
        emit(progress, "write: account_overview")

        if rebates_status["skipped"]:
            emit(progress, f"rebates_current: skipped. {rebates_status['reason']}")
        else:
            emit(progress, f"rebates_current: start dates={len(rebate_dates)}")
            for day in rebate_dates:
                try:
                    day_rows = parser.fetch_current_rebates(resolved.proxy_wallet, date=day)
                    for row in day_rows:
                        row.setdefault("query_date", day)
                    rebates_current.extend(day_rows)
                except Exception as exc:
                    rebate_errors[day] = str(exc)
        write_rows_dataset(
            name="rebates_current",
            rows=rebates_current,
            raw_dir=raw_dir,
            table_dir=table_dir,
            raw_only=raw_only,
            progress=progress,
        )
        write_json(raw_dir / "rebate_errors.json", rebate_errors)

        if include_events:
            slugs = unique_event_slugs(trades, positions.rows, closed_positions.rows)
            events, event_errors = parser.fetch_events(
                slugs, max_workers=event_workers, progress=progress
            )
        else:
            emit(progress, "events: skipped")
        write_json(raw_dir / "events.json", events)
        write_json(raw_dir / "event_errors.json", event_errors)

        if include_snapshot:
            emit(progress, "accounting_snapshot: start")
            snapshot = parser.fetch_accounting_snapshot(resolved.proxy_wallet)
            atomic_write_bytes(raw_dir / "accounting_snapshot.zip", snapshot)
            emit(progress, "write: accounting_snapshot.zip")
    else:
        emit(progress, "account_overview/events/snapshot: skipped in clickhouse-only sink mode")

    counts = {
        "activity": len(activity.rows)
        if write_files
        else (clickhouse_sink.activity_rows if clickhouse_sink is not None else 0),
        "trades": len(trades)
        if write_files
        else (clickhouse_sink.trade_rows if clickhouse_sink is not None else 0),
        "positions": len(positions.rows),
        "closed_positions": len(closed_positions.rows),
        "events": len(events),
        "event_errors": len(event_errors),
        "rebates_current": len(rebates_current),
        "rebate_errors": len(rebate_errors),
        "activity_rewards": len(activity_rewards)
        if write_files
        else (clickhouse_sink.reward_rows if clickhouse_sink is not None else 0),
        "maker_rebate_activity": len(maker_rebate_activity)
        if write_files
        else (clickhouse_sink.maker_rebate_rows if clickhouse_sink is not None else 0),
        "referral_reward_activity": len(referral_reward_activity)
        if write_files
        else (clickhouse_sink.referral_reward_rows if clickhouse_sink is not None else 0),
    }
    clickhouse_summary = None
    if clickhouse_sink is not None:
        clickhouse_summary = {
            "database": clickhouse_sink.database,
            "table": clickhouse_sink.table,
            "insert_queries": clickhouse_sink.insert_queries,
            "activity_rows": clickhouse_sink.activity_rows,
            "trade_rows": clickhouse_sink.trade_rows,
            "reward_rows": clickhouse_sink.reward_rows,
            "maker_rebate_rows": clickhouse_sink.maker_rebate_rows,
            "referral_reward_rows": clickhouse_sink.referral_reward_rows,
        }
        clickhouse_sink.write_run_status(
            user=resolved,
            window=window,
            requested_user=user,
            status="success",
            started_at=run_started_at,
            finished_at=datetime.now(timezone.utc),
            activity_rows=clickhouse_sink.activity_rows,
            trade_rows=clickhouse_sink.trade_rows,
            error="",
        )

    summary = RunSummary(
        run_id=run_id,
        sink_mode=sink_mode,
        user=resolved,
        window=window,
        output_dir=run_dir,
        counts=counts,
        clickhouse=clickhouse_summary,
    )

    if write_files:
        assert run_dir is not None
        manifest = {
            "user": resolved.to_dict(),
            "window": window.to_dict(),
            "counts": counts,
            "pagination": {
                "activity": {
                    "pages": activity.pages,
                    "windows": activity.windows,
                    "truncated": activity.truncated,
                    "source": "data-api/activity",
                },
                "trades": {
                    "source": "derived-from-activity",
                },
                "activity_rewards": {
                    "source": "derived-from-activity",
                    "types": sorted(ACTIVITY_REWARD_TYPES),
                },
                "positions": {
                    "pages": positions.pages,
                    "truncated": positions.truncated,
                    "source": "data-api/positions",
                    "historical": False,
                    "note": positions_note,
                },
                "closed_positions": {
                    "pages": closed_positions.pages,
                    "truncated": closed_positions.truncated,
                    "mode": closed_positions_mode,
                    "skipped": closed_positions_skipped,
                    "note": closed_positions_note,
                    "source": "data-api/closed-positions",
                },
                "rebates_current": {
                    "dates": rebate_dates,
                    "errors": len(rebate_errors),
                    "source": "clob/rebates/current",
                    "requires_auth": False,
                    **rebates_status,
                },
            },
            "rewards_status": rewards_status,
            "raw_only": raw_only,
            "sink_mode": sink_mode,
            "run_id": run_id,
            "clickhouse": clickhouse_summary,
            "events_enabled": include_events,
        }
        write_json(run_dir / "manifest.json", manifest)

    emit(progress, "done")
    return summary
