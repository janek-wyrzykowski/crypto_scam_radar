import json
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession

from spark.batch_baselines import (
    compute_symbol_baselines,
    parse_args as parse_baseline_args,
)
from spark.batch_curate import (
    curate_cert_raw,
    curate_market_raw,
    parse_args as parse_curate_args,
    write_curated_parquet,
)


class BatchPipelineTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("crypto-scam-radar-batch-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _market_line(
        self, symbol, close_time, last_price, count, quote_volume, poll_id="poll-1"
    ):
        envelope = {
            "poll_id": poll_id,
            "poll_received_at": "2026-12-08T16:42:42.126+01:00",
            "value": {
                "symbol": symbol,
                "lastPrice": str(last_price),
                "priceChangePercent": "1.5",
                "weightedAvgPrice": str(last_price),
                "volume": "100.0",
                "quoteVolume": str(quote_volume),
                "count": str(count),
                "openTime": close_time - 86400000,
                "closeTime": close_time,
            },
        }
        return json.dumps(envelope)

    def test_curate_market_raw_deduplicates_computes_deltas_and_flags_invalid(self):
        lines = [
            self._market_line(" btcusdt ", 1796744400000, 100.0, 1000, 10000.0, "p1"),
            # Exact duplicate (symbol, closeTime) should be deduplicated
            self._market_line("BTCUSDT", 1796744400000, 100.0, 1000, 10000.0, "p1-dup"),
            self._market_line("BTCUSDT", 1796745000000, 102.0, 1600, 16000.0, "p2"),
            # Flat ticker JSON fallback (no NiFi envelope)
            json.dumps(
                {
                    "symbol": "ethusdt",
                    "lastPrice": "3000.0",
                    "priceChangePercent": "-0.5",
                    "quoteVolume": "50000.0",
                    "count": "500",
                    "closeTime": "1796744400000",
                }
            ),
            # Malformed JSON must be retained with is_valid=False
            "{not-valid-json",
        ]
        raw_df = self.spark.createDataFrame([(line,) for line in lines], ["value"])

        curated = curate_market_raw(raw_df)
        btc_rows = (
            curated.filter("symbol = 'BTCUSDT'")
            .orderBy("exchange_close_time_ms")
            .collect()
        )
        eth_rows = curated.filter("symbol = 'ETHUSDT'").collect()
        invalid_rows = curated.filter("NOT is_valid").collect()

        self.assertEqual(len(btc_rows), 2)
        self.assertEqual(btc_rows[0].snapshot_comparison_status, "baseline")
        self.assertIsNone(btc_rows[0].price_return_percent)
        self.assertEqual(btc_rows[1].snapshot_comparison_status, "compared")
        self.assertAlmostEqual(btc_rows[1].snapshot_interval_seconds, 600.0)
        self.assertAlmostEqual(btc_rows[1].price_return_percent, 2.0)
        self.assertEqual(btc_rows[1].net_trade_count_delta, 600)
        self.assertAlmostEqual(btc_rows[1].net_trade_count_per_second, 1.0)
        self.assertAlmostEqual(btc_rows[1].net_quote_volume_delta, 6000.0)
        self.assertAlmostEqual(btc_rows[1].net_quote_volume_per_second, 10.0)
        self.assertEqual(btc_rows[1].event_date, "2026-12-08")

        self.assertEqual(len(eth_rows), 1)
        self.assertTrue(eth_rows[0].is_valid)
        self.assertIsNone(eth_rows[0].poll_id)

        self.assertEqual(len(invalid_rows), 1)
        self.assertIn("invalid_json", invalid_rows[0].validation_errors)
        self.assertEqual(invalid_rows[0].event_date, "unknown")

    def test_curate_cert_raw_handles_unquoted_and_quoted_lines_and_lexical_features(
        self,
    ):
        lines = [
            # Exact live unquoted NiFi ReplaceText format observed on HDFS
            '{"timestamp":1795645304258,"value":ww1.cryptotelle.com}',
            # Duplicate of the same (domain, timestamp)
            '{"timestamp":1795645304258,"value":  WW1.CryptoTelle.COM. }',
            # Standard quoted JSON format with wildcard, hyphens, and digits
            '{"timestamp":1795645310000,"value":"*.airdrop-crypto24.xyz."}',
            # Invalid whitespace-only domain
            '{"timestamp":1795645320000,"value":"   "}',
            # Completely corrupt line
            "corrupt-line",
        ]
        raw_df = self.spark.createDataFrame([(line,) for line in lines], ["value"])

        curated = curate_cert_raw(raw_df)
        valid = curated.filter("is_valid").orderBy("event_timestamp_ms").collect()
        invalid = curated.filter("NOT is_valid").collect()

        self.assertEqual(len(valid), 2)
        self.assertEqual(valid[0].domain, "ww1.cryptotelle.com")
        self.assertEqual(valid[0].tld, "com")
        self.assertEqual(valid[0].subdomain_depth, 1)
        self.assertEqual(valid[0].digit_count, 1)
        self.assertEqual(valid[0].hyphen_count, 0)
        self.assertFalse(valid[0].is_wildcard)
        self.assertEqual(valid[0].event_date, "2026-11-25")

        self.assertEqual(valid[1].domain, "*.airdrop-crypto24.xyz")
        self.assertEqual(valid[1].tld, "xyz")
        self.assertEqual(valid[1].subdomain_depth, 0)
        self.assertEqual(valid[1].digit_count, 2)
        self.assertEqual(valid[1].hyphen_count, 1)
        self.assertTrue(valid[1].is_wildcard)

        self.assertEqual(len(invalid), 2)
        error_sets = [set(row.validation_errors) for row in invalid]
        self.assertTrue(any("missing_domain" in errs for errs in error_sets))
        self.assertTrue(any("invalid_timestamp" in errs for errs in error_sets))

    def test_compute_symbol_baselines_and_parquet_round_trip(self):
        # 5 BTCUSDT snapshots -> 4 compared intervals; 2 ETHUSDT snapshots -> 1 compared
        # Returns for BTCUSDT: +1%, +1%, +3%, +5% -> median=2.0%, MAD=1.0% (approx/exact)
        prices = [100.0, 101.0, 102.01, 105.0703, 110.323815]
        lines = []
        base_ts = 1796740000000
        for i, price in enumerate(prices):
            lines.append(
                self._market_line(
                    "BTCUSDT",
                    base_ts + i * 600_000,
                    price,
                    1000 + i * 600,
                    10000.0 + i * 6000.0,
                    poll_id=f"p{i}",
                )
            )
        lines.append(
            self._market_line("ETHUSDT", base_ts, 2000.0, 100, 5000.0, poll_id="e0")
        )
        lines.append(
            self._market_line(
                "ETHUSDT", base_ts + 600_000, 2020.0, 200, 6000.0, poll_id="e1"
            )
        )

        raw_df = self.spark.createDataFrame([(line,) for line in lines], ["value"])
        curated = curate_market_raw(raw_df)

        with tempfile.TemporaryDirectory() as tmpdir:
            parquet_path = str(Path(tmpdir) / "curated_market")
            write_curated_parquet(curated, parquet_path)

            reloaded = self.spark.read.parquet(parquet_path)
            baselines = compute_symbol_baselines(
                reloaded, min_samples=3, computed_at_ms=1796745000000
            ).collect()

        self.assertEqual(len(baselines), 1)
        btc = baselines[0]
        self.assertEqual(btc.symbol, "BTCUSDT")
        self.assertEqual(btc.sample_count, 4)
        self.assertAlmostEqual(btc.mean_price_return_pct, 2.5, places=3)
        self.assertAlmostEqual(btc.median_volume_rate, 10.0, places=3)
        self.assertAlmostEqual(btc.mad_volume_rate, 0.0, places=3)
        self.assertAlmostEqual(btc.median_trade_rate, 1.0, places=3)
        self.assertEqual(btc.computed_at_ms, 1796745000000)

    def test_cli_argument_validation(self):
        curate_args = parse_curate_args(["--dataset", "market"])
        self.assertEqual(curate_args.dataset, "market")
        self.assertEqual(curate_args.write_mode, "overwrite")

        base_args = parse_baseline_args(["--min-samples", "10"])
        self.assertEqual(base_args.min_samples, 10)
        with self.assertRaises(SystemExit):
            parse_baseline_args(["--min-samples", "0"])

    def test_market_input_vs_output_completeness_and_field_consistency(self):
        """Compare raw input records against curated Parquet for zero silent loss."""
        expected_by_key = {
            ("BTCUSDT", 1796744400000): (64500.5, 1200000.25, 15000),
            ("BTCUSDT", 1796745000000): (64823.0, 1250000.75, 15450),
            ("ETHUSDT", 1796744400000): (3200.0, 800000.0, 9000),
            ("SOLUSDT", 1796744400000): (185.25, 450000.5, 6200),
        }
        raw_lines = [
            self._market_line(sym, ts, price, count, vol, poll_id=f"p-{sym}-{ts}")
            for (sym, ts), (price, vol, count) in expected_by_key.items()
        ]
        # Add 1 exact duplicate + 2 malformed/invalid records
        raw_lines.append(
            self._market_line("BTCUSDT", 1796744400000, 64500.5, 15000, 1200000.25, "dup")
        )
        raw_lines.append("{corrupt-json")
        raw_lines.append(self._market_line("BADUSDT", 1796744400000, -1.0, 10, 100.0, "bad"))

        raw_df = self.spark.createDataFrame([(line,) for line in raw_lines], ["value"])
        curated = curate_market_raw(raw_df)
        rows = curated.collect()

        valid_rows = [r for r in rows if r.is_valid]
        invalid_rows = [r for r in rows if not r.is_valid]

        # Completeness invariant: unique_valid + exact_duplicates + invalid == total raw input
        self.assertEqual(len(valid_rows), len(expected_by_key))
        self.assertEqual(len(invalid_rows), 2)
        self.assertEqual(len(valid_rows) + 1 + len(invalid_rows), len(raw_lines))

        # Field-level consistency check: every valid input value preserved exactly
        actual_by_key = {
            (r.symbol, r.exchange_close_time_ms): (
                r.last_price,
                r.quote_volume,
                r.trade_count,
            )
            for r in valid_rows
        }
        self.assertEqual(set(actual_by_key.keys()), set(expected_by_key.keys()))
        for key, (exp_price, exp_vol, exp_cnt) in expected_by_key.items():
            act_price, act_vol, act_cnt = actual_by_key[key]
            self.assertAlmostEqual(act_price, exp_price)
            self.assertAlmostEqual(act_vol, exp_vol)
            self.assertEqual(act_cnt, exp_cnt)

    def test_cert_input_vs_output_completeness_and_ecosystem_consistency(self):
        """Compare raw certificate lines against curated output for completeness."""
        raw_lines = [
            '{"timestamp":1795645304258,"value":binance-airdrop.xyz}',
            '{"timestamp":1795645305000,"value":"secure-metamask.io."}',
            '{"timestamp":1795645306000,"value":"method-analytics.com"}',
            '{"timestamp":1795645307000,"value":"   "}',
        ]
        raw_df = self.spark.createDataFrame([(line,) for line in raw_lines], ["value"])
        curated = curate_cert_raw(raw_df).collect()

        valid = {r.domain: r for r in curated if r.is_valid}
        invalid = [r for r in curated if not r.is_valid]

        self.assertEqual(len(valid) + len(invalid), len(raw_lines))
        self.assertEqual(
            set(valid.keys()),
            {"binance-airdrop.xyz", "secure-metamask.io", "method-analytics.com"},
        )
        self.assertTrue(valid["binance-airdrop.xyz"].is_crypto_related)
        self.assertIn("binance", valid["binance-airdrop.xyz"].matched_ecosystems)
        self.assertTrue(valid["secure-metamask.io"].is_crypto_related)
        self.assertIn("wallets", valid["secure-metamask.io"].matched_ecosystems)
        self.assertFalse(valid["method-analytics.com"].is_crypto_related)


if __name__ == "__main__":
    unittest.main()
