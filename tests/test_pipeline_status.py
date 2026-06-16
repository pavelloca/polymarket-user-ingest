from __future__ import annotations

import unittest
from unittest.mock import patch

from polymarket_user_ingest import pipeline
from polymarket_user_ingest.models import ClickHouseOptions, PaginatedResult, ResolvedUser


class FakeClickHouseSink:
    def __init__(self) -> None:
        self.activity_rows = 0
        self.trade_rows = 0
        self.reward_rows = 0
        self.maker_rebate_rows = 0
        self.referral_reward_rows = 0
        self.insert_queries = 0
        self.database = "polymarket"
        self.table = "activity"
        self.closed = False
        self.statuses: list[dict[str, object]] = []

    def write_user(self, user: ResolvedUser) -> None:
        self.user = user

    def write_run_status(self, **kwargs) -> None:
        self.statuses.append(kwargs)

    def write_activity(self, rows: list[dict[str, object]]) -> None:
        self.activity_rows += len(rows)
        self.trade_rows += sum(1 for row in rows if row.get("type") == "TRADE")
        self.reward_rows += sum(
            1 for row in rows if row.get("type") in {"REWARD", "MAKER_REBATE", "REFERRAL_REWARD"}
        )
        self.maker_rebate_rows += sum(1 for row in rows if row.get("type") == "MAKER_REBATE")
        self.referral_reward_rows += sum(1 for row in rows if row.get("type") == "REFERRAL_REWARD")

    def close(self) -> None:
        self.closed = True


class InterruptingParser:
    def __init__(self, *args, **kwargs) -> None:
        pass

    def resolve_user(self, user: str) -> ResolvedUser:
        return ResolvedUser(
            requested=user,
            proxy_wallet="0xabc",
            display_name="ColdMath",
            profile={},
            resolution="search",
            candidates=[],
        )

    def fetch_activity_history(self, proxy_wallet: str, **kwargs) -> PaginatedResult:
        checkpoint = kwargs["checkpoint"]
        checkpoint(
            1,
            1,
            PaginatedResult(
                rows=[{"proxyWallet": proxy_wallet, "timestamp": 1, "type": "TRADE"}],
                truncated=False,
                pages=1,
            ),
        )
        raise KeyboardInterrupt()


class PipelineStatusTests(unittest.TestCase):
    def test_rebate_dates_skip_unbounded_runs(self) -> None:
        window = pipeline.parse_time_window(None, None)

        dates, status = pipeline.rebate_dates_for_window(
            start_date=None,
            end_date=None,
            start=window.start,
            end=window.end,
        )

        self.assertEqual(dates, [])
        self.assertTrue(status["skipped"])
        self.assertIn("unbounded", status["reason"])

    def test_rebate_dates_allow_small_bounded_window(self) -> None:
        window = pipeline.parse_time_window("2026-05-29", "2026-05-30")

        dates, status = pipeline.rebate_dates_for_window(
            start_date="2026-05-29",
            end_date="2026-05-30",
            start=window.start,
            end=window.end,
        )

        self.assertEqual(dates, ["2026-05-29", "2026-05-30"])
        self.assertFalse(status["skipped"])

    def test_rebate_dates_skip_large_bounded_window(self) -> None:
        window = pipeline.parse_time_window("2026-01-01", "2026-03-01")

        dates, status = pipeline.rebate_dates_for_window(
            start_date="2026-01-01",
            end_date="2026-03-01",
            start=window.start,
            end=window.end,
        )

        self.assertEqual(dates, [])
        self.assertTrue(status["skipped"])
        self.assertIn("max supported", status["reason"])

    def test_clickhouse_run_is_marked_partial_on_keyboard_interrupt(self) -> None:
        sink = FakeClickHouseSink()
        options = ClickHouseOptions(
            dsn=None,
            host="localhost",
            port=8123,
            username="default",
            password="",
            database="polymarket",
            table="activity",
            secure=False,
            batch_size=50000,
            create_schema=True,
            async_insert=True,
        )

        with (
            patch.object(pipeline, "PolymarketUserParser", InterruptingParser),
            patch.object(pipeline, "create_activity_sink", return_value=sink),
            self.assertRaises(KeyboardInterrupt),
        ):
            pipeline.parse_user_data(
                "coldmath",
                output_root=pipeline.Path("output"),
                start_date=None,
                end_date=None,
                include_events=False,
                include_snapshot=False,
                raw_only=False,
                sink_mode="clickhouse",
                clickhouse_options=options,
                event_workers=1,
                closed_positions_mode="auto",
                timeout=1,
                retries=0,
                progress=None,
            )

        self.assertTrue(sink.closed)
        self.assertEqual([status["status"] for status in sink.statuses], ["running", "partial"])
        self.assertEqual(sink.statuses[-1]["activity_rows"], 1)
        self.assertEqual(sink.statuses[-1]["trade_rows"], 1)
        self.assertEqual(sink.statuses[-1]["error"], "interrupted")


if __name__ == "__main__":
    unittest.main()
