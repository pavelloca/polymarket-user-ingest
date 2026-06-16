import unittest

from polymarket_user_ingest.models import PaginatedResult
from polymarket_user_ingest.polymarket import PolymarketUserParser


class CursorParser(PolymarketUserParser):
    def __init__(self, results):
        super().__init__()
        self.results = list(results)
        self.starts = []

    def fetch_offset_paginated(
        self, path, *, params, page_size, max_offset, progress, label, max_workers=1
    ):
        self.starts.append(params["start"])
        if not self.results:
            raise AssertionError("Unexpected extra cursor fetch")
        return self.results.pop(0)


class ParallelOffsetParser(PolymarketUserParser):
    def __init__(self, pages):
        super().__init__(activity_workers=4)
        self.pages = pages
        self.offsets = []

    def fetch_offset_page(self, path, *, params, page_size, offset, progress, label):
        self.offsets.append(offset)
        return offset, self.pages[offset]


class ProfileProxyParser(PolymarketUserParser):
    def get_public_profile(self, address):
        return {
            "proxyWallet": "0x33f6438a373f4c7a2fc4adce1e5b00f222514f18",
            "name": "profile-name",
        }


class EmptyThenRowsParser(PolymarketUserParser):
    def __init__(self):
        super().__init__(retry_sleep=0)
        self.responses = [
            [],
            [{"timestamp": 1}],
        ]

    def request(self, *args, **kwargs):
        return self.responses.pop(0)


class RebatesParser(PolymarketUserParser):
    def __init__(self):
        super().__init__()
        self.calls = []

    def request(self, base_url, path, *, params=None, **kwargs):
        self.calls.append((base_url, path, params))
        return [{"rebated_fees_usdc": "0.123"}]


class EmptyRebatesParser(PolymarketUserParser):
    def request(self, base_url, path, *, params=None, **kwargs):
        return None


class ClosedPositionsDateIgnoringParser(PolymarketUserParser):
    def __init__(self):
        super().__init__()
        self.pages = {
            0: [{"timestamp": 300, "slug": "too-new"}] * 49
            + [{"timestamp": 200, "slug": "window-end"}],
            50: [
                {"timestamp": 150, "slug": "inside-window"},
                {"timestamp": 90, "slug": "too-old"},
            ],
        }
        self.offsets = []

    def request(self, base_url, path, *, params=None, **kwargs):
        self.offsets.append(params["offset"])
        return self.pages[params["offset"]]


class ActivityCursorTests(unittest.TestCase):
    def test_wallet_resolution_keeps_explicit_activity_user_address(self):
        parser = ProfileProxyParser()

        resolved = parser.resolve_user("0xb27bc932bf8110d8f78e55da7d5f0497a18b5b82")

        self.assertEqual(resolved.resolution, "wallet")
        self.assertEqual(resolved.display_name, "profile-name")
        self.assertEqual(resolved.proxy_wallet, "0xb27bc932bf8110d8f78e55da7d5f0497a18b5b82")

    def test_activity_empty_page_is_retried_before_treating_as_end(self):
        parser = EmptyThenRowsParser()

        _, batch = parser.fetch_offset_page(
            "/activity",
            params={"user": "0xabc"},
            page_size=500,
            offset=0,
            progress=None,
            label="activity",
        )

        self.assertEqual(batch, [{"timestamp": 1}])

    def test_clickhouse_only_activity_cursor_advances_without_retaining_rows(self):
        parser = CursorParser(
            [
                PaginatedResult(
                    rows=[{"timestamp": 10}, {"timestamp": 20}],
                    truncated=True,
                    pages=7,
                ),
                PaginatedResult(
                    rows=[{"timestamp": 20}, {"timestamp": 30}],
                    truncated=False,
                    pages=2,
                ),
                PaginatedResult(
                    rows=[],
                    truncated=False,
                    pages=1,
                ),
            ]
        )
        checkpoints = []

        result = parser.fetch_activity_history(
            "0xabc",
            start_timestamp=0,
            end_timestamp=100,
            progress=None,
            keep_rows=False,
            checkpoint=lambda start, end, page: checkpoints.append((start, end, len(page.rows))),
        )

        self.assertEqual(parser.starts, [0, 20, 31])
        self.assertEqual(checkpoints, [(0, 20, 2), (20, 100, 2)])
        self.assertEqual(result.rows, [])
        self.assertEqual(result.pages, 10)
        self.assertEqual(result.windows, 2)

    def test_activity_cursor_continues_after_short_page_when_probe_finds_rows(self):
        parser = CursorParser(
            [
                PaginatedResult(
                    rows=[{"timestamp": 10}, {"timestamp": 20}],
                    truncated=False,
                    pages=2,
                ),
                PaginatedResult(
                    rows=[{"timestamp": 21}],
                    truncated=False,
                    pages=1,
                ),
                PaginatedResult(
                    rows=[{"timestamp": 20}, {"timestamp": 30}],
                    truncated=False,
                    pages=2,
                ),
                PaginatedResult(
                    rows=[],
                    truncated=False,
                    pages=1,
                ),
            ]
        )
        checkpoints = []

        result = parser.fetch_activity_history(
            "0xabc",
            start_timestamp=0,
            end_timestamp=100,
            progress=None,
            keep_rows=False,
            checkpoint=lambda start, end, page: checkpoints.append((start, end, len(page.rows))),
        )

        self.assertEqual(parser.starts, [0, 21, 20, 31])
        self.assertEqual(checkpoints, [(0, 20, 2), (20, 100, 2)])
        self.assertEqual(result.rows, [])
        self.assertEqual(result.pages, 6)
        self.assertEqual(result.windows, 2)

    def test_activity_cursor_retries_empty_window_when_desc_probe_finds_rows(self):
        parser = CursorParser(
            [
                PaginatedResult(
                    rows=[],
                    truncated=False,
                    pages=1,
                ),
                PaginatedResult(
                    rows=[{"timestamp": 100}],
                    truncated=False,
                    pages=1,
                ),
                PaginatedResult(
                    rows=[{"timestamp": 10}],
                    truncated=False,
                    pages=1,
                ),
                PaginatedResult(
                    rows=[],
                    truncated=False,
                    pages=1,
                ),
            ]
        )
        checkpoints = []

        result = parser.fetch_activity_history(
            "0xabc",
            start_timestamp=0,
            end_timestamp=100,
            progress=None,
            keep_rows=False,
            checkpoint=lambda start, end, page: checkpoints.append((start, end, len(page.rows))),
        )

        self.assertEqual(parser.starts, [0, 0, 0, 11])
        self.assertEqual(checkpoints, [(0, 100, 1)])
        self.assertEqual(result.rows, [])
        self.assertEqual(result.pages, 4)
        self.assertEqual(result.windows, 1)

    def test_activity_cursor_rejects_non_advancing_truncated_window(self):
        parser = CursorParser(
            [
                PaginatedResult(
                    rows=[{"timestamp": 10}],
                    truncated=True,
                    pages=7,
                ),
            ]
        )

        with self.assertRaisesRegex(RuntimeError, "cannot advance safely"):
            parser.fetch_activity_history(
                "0xabc",
                start_timestamp=10,
                end_timestamp=100,
                progress=None,
                keep_rows=False,
                checkpoint=None,
            )

    def test_parallel_offset_pagination_fetches_pages_in_waves(self):
        pages = {
            0: [{"timestamp": 1}] * 500,
            500: [{"timestamp": 2}] * 500,
            1000: [{"timestamp": 3}] * 250,
            1500: [],
            2000: [],
        }
        parser = ParallelOffsetParser(pages)

        result = parser.fetch_offset_paginated(
            "/activity",
            params={"user": "0xabc"},
            page_size=500,
            max_offset=2000,
            progress=None,
            label="activity",
            max_workers=4,
        )

        self.assertEqual(parser.offsets[0], 0)
        self.assertEqual(sorted(parser.offsets), [0, 500, 1000, 1500, 2000])
        self.assertFalse(result.truncated)
        self.assertEqual(result.pages, 3)
        self.assertEqual(len(result.rows), 1250)

    def test_parallel_offset_pagination_marks_truncated_at_offset_cap(self):
        pages = {
            0: [{"timestamp": 1}] * 500,
            500: [{"timestamp": 2}] * 500,
            1000: [{"timestamp": 3}] * 500,
        }
        parser = ParallelOffsetParser(pages)

        result = parser.fetch_offset_paginated(
            "/activity",
            params={"user": "0xabc"},
            page_size=500,
            max_offset=1000,
            progress=None,
            label="activity",
            max_workers=4,
        )

        self.assertEqual(parser.offsets[0], 0)
        self.assertEqual(sorted(parser.offsets), [0, 500, 1000])
        self.assertTrue(result.truncated)
        self.assertEqual(result.pages, 3)
        self.assertEqual(len(result.rows), 1500)

    def test_fetch_current_rebates_uses_public_clob_endpoint(self):
        parser = RebatesParser()

        rows = parser.fetch_current_rebates("0xabc", date="2026-05-29")

        self.assertEqual(rows, [{"rebated_fees_usdc": "0.123"}])
        self.assertEqual(
            parser.calls,
            [
                (
                    "https://clob.polymarket.com",
                    "/rebates/current",
                    {"date": "2026-05-29", "maker_address": "0xabc"},
                )
            ],
        )

    def test_fetch_current_rebates_treats_null_as_empty(self):
        parser = EmptyRebatesParser()

        self.assertEqual(parser.fetch_current_rebates("0xabc", date="2026-05-29"), [])

    def test_derive_activity_reward_rows_keeps_reward_rebate_types(self):
        parser = PolymarketUserParser()

        rows = parser.derive_activity_reward_rows(
            [
                {"type": "TRADE", "timestamp": 1},
                {"type": "REWARD", "timestamp": 2},
                {"type": "MAKER_REBATE", "timestamp": 3},
                {"type": "REFERRAL_REWARD", "timestamp": 4},
            ]
        )

        self.assertEqual(
            [row["type"] for row in rows], ["REWARD", "MAKER_REBATE", "REFERRAL_REWARD"]
        )
        self.assertEqual([row["source"] for row in rows], ["activity", "activity", "activity"])

    def test_closed_positions_are_filtered_locally_when_endpoint_ignores_dates(self):
        parser = ClosedPositionsDateIgnoringParser()

        result = parser.fetch_closed_positions(
            "0xabc",
            start_timestamp=100,
            end_timestamp=200,
            progress=None,
        )

        self.assertEqual(parser.offsets, [0, 50])
        self.assertEqual([row["slug"] for row in result.rows], ["window-end", "inside-window"])
        self.assertFalse(result.truncated)


if __name__ == "__main__":
    unittest.main()
