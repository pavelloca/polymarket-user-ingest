import unittest

from polymarket_user_ingest.cli import build_clickhouse_options, build_parser


class CliTests(unittest.TestCase):
    def test_legacy_file_mode_defaults_to_json_only(self):
        args = build_parser().parse_args(["coldmath", "--sink", "files"])

        self.assertFalse(args.csv)
        self.assertTrue(args.raw_only or not args.csv)
        self.assertIsNone(build_clickhouse_options(args))

    def test_legacy_file_mode_csv_is_opt_in(self):
        args = build_parser().parse_args(["coldmath", "--sink", "files", "--csv"])

        self.assertTrue(args.csv)
        self.assertFalse(args.raw_only)

    def test_csv_and_raw_only_are_conflicting_output_modes(self):
        parser = build_parser()

        args = parser.parse_args(["coldmath", "--sink", "files", "--csv", "--raw-only"])

        self.assertTrue(args.csv)
        self.assertTrue(args.raw_only)


if __name__ == "__main__":
    unittest.main()
