import unittest
from datetime import datetime, timezone

from polymarket_user_ingest.clickhouse import (
    CLICKHOUSE_ACTIVITY_COLUMNS,
    CLICKHOUSE_INGEST_RUNS_COLUMNS,
    CLICKHOUSE_USERS_COLUMNS,
    ClickHouseActivitySink,
    normalize_activity_row,
)
from polymarket_user_ingest.models import ResolvedUser, TimeWindow


class FakeClickHouseClient:
    def __init__(self):
        self.commands = []
        self.inserts = []

    def command(self, sql):
        self.commands.append(sql)

    def insert(self, table, data, column_names, database=None, settings=None):
        self.inserts.append(
            {
                "table": table,
                "data": list(data),
                "column_names": list(column_names),
                "database": database,
                "settings": settings,
            }
        )


class ClickHouseActivityTests(unittest.TestCase):
    def test_normalize_activity_row_keeps_only_storage_columns(self):
        row = {
            "proxyWallet": "0xABC",
            "timestamp": "1776729602",
            "conditionId": "0xcondition",
            "type": "TRADE",
            "size": "49.7301",
            "usdcSize": "8.67",
            "transactionHash": "0xhash",
            "price": "0.17",
            "asset": (
                "42064548020767218947502863845986491040919433730605315711603668936817918539545"
            ),
            "side": "BUY",
            "outcomeIndex": "0",
            "title": "Market title",
            "slug": "market-slug",
            "eventSlug": "event-slug",
            "outcome": "Yes",
            "name": "duplicated user metadata",
            "bio": "not stored in activity fact table",
        }

        normalized = normalize_activity_row(row, run_id="00000000-0000-0000-0000-000000000001")

        self.assertEqual(len(normalized), len(CLICKHOUSE_ACTIVITY_COLUMNS))
        self.assertEqual(normalized[0], "00000000-0000-0000-0000-000000000001")
        self.assertEqual(normalized[1], "0xabc")
        self.assertEqual(normalized[2], 1776729602)
        self.assertEqual(normalized[3], "TRADE")
        self.assertIsInstance(normalized[8], int)
        self.assertEqual(normalized[9], "BUY")
        self.assertEqual(normalized[12], "Market title")
        self.assertNotIn("duplicated user metadata", normalized[:-1])
        self.assertIn('"bio":"not stored in activity fact table"', normalized[-1])
        self.assertEqual(
            normalized[-2],
            "42064548020767218947502863845986491040919433730605315711603668936817918539545",
        )

    def test_sink_flushes_full_and_remaining_batches(self):
        client = FakeClickHouseClient()
        sink = ClickHouseActivitySink(
            client=client,
            database="polymarket",
            table="activity",
            run_id="00000000-0000-0000-0000-000000000001",
            batch_size=2,
            create_schema=False,
        )

        sink.write_activity(
            [
                {"proxyWallet": "0xabc", "timestamp": 1, "type": "TRADE"},
                {"proxyWallet": "0xabc", "timestamp": 2, "type": "TRADE"},
                {"proxyWallet": "0xabc", "timestamp": 3, "type": "TRADE"},
            ]
        )
        sink.close()

        self.assertEqual([len(insert["data"]) for insert in client.inserts], [2, 1])
        self.assertEqual(client.inserts[0]["table"], "activity")
        self.assertEqual(client.inserts[0]["database"], "polymarket")
        self.assertEqual(client.inserts[0]["column_names"], CLICKHOUSE_ACTIVITY_COLUMNS)

    def test_sink_skips_duplicate_activity_rows_inside_run(self):
        client = FakeClickHouseClient()
        sink = ClickHouseActivitySink(
            client=client,
            database="polymarket",
            table="activity",
            run_id="00000000-0000-0000-0000-000000000001",
            batch_size=10,
            create_schema=False,
        )

        duplicate = {
            "proxyWallet": "0xabc",
            "timestamp": 1,
            "type": "TRADE",
            "transactionHash": "0xhash",
            "conditionId": "0xcondition",
            "asset": "1",
            "side": "BUY",
            "outcomeIndex": "0",
            "size": "10",
            "usdcSize": "5",
            "price": "0.5",
        }
        sink.write_activity([duplicate, dict(duplicate)])
        sink.close()

        self.assertEqual(sink.activity_rows, 1)
        self.assertEqual(sink.trade_rows, 1)
        self.assertEqual(len(client.inserts[-1]["data"]), 1)

    def test_sink_counts_reward_activity_rows(self):
        client = FakeClickHouseClient()
        sink = ClickHouseActivitySink(
            client=client,
            database="polymarket",
            table="activity",
            run_id="00000000-0000-0000-0000-000000000001",
            batch_size=10,
            create_schema=False,
        )

        sink.write_activity(
            [
                {"proxyWallet": "0xabc", "timestamp": 1, "type": "REWARD"},
                {"proxyWallet": "0xabc", "timestamp": 2, "type": "MAKER_REBATE"},
                {"proxyWallet": "0xabc", "timestamp": 3, "type": "REFERRAL_REWARD"},
                {"proxyWallet": "0xabc", "timestamp": 4, "type": "TRADE"},
            ]
        )

        self.assertEqual(sink.activity_rows, 4)
        self.assertEqual(sink.reward_rows, 3)
        self.assertEqual(sink.maker_rebate_rows, 1)
        self.assertEqual(sink.referral_reward_rows, 1)
        self.assertEqual(sink.trade_rows, 1)

    def test_create_schema_includes_users_and_ingest_runs(self):
        client = FakeClickHouseClient()
        ClickHouseActivitySink(
            client=client,
            database="polymarket",
            table="activity",
            run_id="00000000-0000-0000-0000-000000000001",
            batch_size=2,
            create_schema=True,
        )

        commands = "\n".join(client.commands)
        self.assertIn(
            "ALTER TABLE `polymarket`.`activity` ADD COLUMN IF NOT EXISTS asset_raw", commands
        )
        self.assertIn(
            "ALTER TABLE `polymarket`.`activity` ADD COLUMN IF NOT EXISTS payload_json", commands
        )
        self.assertIn("CREATE TABLE IF NOT EXISTS `polymarket`.`users`", commands)
        self.assertIn("CREATE TABLE IF NOT EXISTS `polymarket`.`ingest_runs`", commands)
        self.assertIn("CREATE VIEW IF NOT EXISTS `polymarket`.`trades`", commands)
        self.assertIn("CREATE VIEW IF NOT EXISTS `polymarket`.`activity_rewards`", commands)
        self.assertIn("CREATE VIEW IF NOT EXISTS `polymarket`.`maker_rebates`", commands)

    def test_writes_user_metadata(self):
        client = FakeClickHouseClient()
        sink = ClickHouseActivitySink(
            client=client,
            database="polymarket",
            table="activity",
            run_id="00000000-0000-0000-0000-000000000001",
            batch_size=2,
            create_schema=False,
        )
        user = ResolvedUser(
            requested="coldmath",
            proxy_wallet="0xABC",
            display_name="ColdMath",
            profile={"name": "ColdMath"},
            resolution="search",
            candidates=[],
        )

        sink.write_user(user)

        insert = client.inserts[-1]
        self.assertEqual(insert["table"], "users")
        self.assertEqual(insert["column_names"], CLICKHOUSE_USERS_COLUMNS)
        self.assertEqual(insert["data"][0][0], "0xabc")
        self.assertEqual(insert["data"][0][1], "ColdMath")
        self.assertIn('"name":"ColdMath"', insert["data"][0][4])

    def test_writes_ingest_run_status_rows(self):
        client = FakeClickHouseClient()
        sink = ClickHouseActivitySink(
            client=client,
            database="polymarket",
            table="activity",
            run_id="00000000-0000-0000-0000-000000000001",
            batch_size=2,
            create_schema=False,
        )
        user = ResolvedUser(
            requested="coldmath",
            proxy_wallet="0xABC",
            display_name="ColdMath",
            profile={},
            resolution="search",
            candidates=[],
        )
        window = TimeWindow(
            start=datetime(2026, 4, 20, tzinfo=timezone.utc),
            end=datetime(2026, 4, 20, 23, 59, 59, tzinfo=timezone.utc),
        )
        started_at = datetime(2026, 5, 26, 12, 0, tzinfo=timezone.utc)
        finished_at = datetime(2026, 5, 26, 12, 1, tzinfo=timezone.utc)

        sink.write_run_status(
            user=user,
            window=window,
            requested_user="coldmath",
            status="success",
            started_at=started_at,
            finished_at=finished_at,
            activity_rows=4382,
            trade_rows=4252,
            error="",
        )

        insert = client.inserts[-1]
        self.assertEqual(insert["table"], "ingest_runs")
        self.assertEqual(insert["column_names"], CLICKHOUSE_INGEST_RUNS_COLUMNS)
        self.assertEqual(insert["data"][0][0], "00000000-0000-0000-0000-000000000001")
        self.assertEqual(insert["data"][0][7], "success")
        self.assertEqual(insert["data"][0][8], 4382)


if __name__ == "__main__":
    unittest.main()
