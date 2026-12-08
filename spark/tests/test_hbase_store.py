import unittest

from spark.hbase_store import (
    HBaseAnomalyWriter,
    HBaseBaselineStore,
    HBaseStateWriter,
    decode_anomaly_event,
    decode_symbol_baseline,
    encode_anomaly_event,
    encode_symbol_baseline,
    encode_symbol_state,
    make_anomaly_row_key,
)


class _FakeBatch:
    def __init__(self, puts, store=None, fail_with=None):
        self._puts = puts
        self._store = store
        self._fail_with = fail_with

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc_type is None and self._fail_with is not None:
            raise self._fail_with
        return False

    def put(self, row_key, values):
        self._puts.append((row_key, values))
        if self._store is not None:
            merged = dict(self._store.get(row_key, {}))
            merged.update(values)
            self._store[row_key] = merged


class _FakeTable:
    def __init__(
        self, fail_rows_with=None, fail_batch_with=None, existing=None, store=None
    ):
        self._fail_rows_with = fail_rows_with
        self._fail_batch_with = fail_batch_with
        self._existing = existing
        self._store = store if store is not None else {}
        self.puts = []

    def rows(self, keys, columns=None):
        if self._fail_rows_with is not None:
            raise self._fail_rows_with
        if self._existing is not None:
            return self._existing
        result = []
        for key in keys:
            cells = self._store.get(key)
            if cells:
                result.append((key, cells))
        return result

    def scan(self, columns=None, limit=None):
        if self._fail_rows_with is not None:
            raise self._fail_rows_with
        items = sorted(self._store.items(), key=lambda kv: kv[0])
        if limit is not None:
            items = items[:limit]
        return items

    def batch(self, timestamp=None, batch_size=None):
        return _FakeBatch(
            self.puts, store=self._store, fail_with=self._fail_batch_with
        )


class _FakeConnection:
    def __init__(
        self,
        table,
        tables=(
            b"crypto_scam_radar:symbol_state",
            b"crypto_scam_radar:anomaly_events",
        ),
    ):
        self._table = table
        self._tables = tables
        self.closed = False

    def tables(self):
        return list(self._tables)

    def table(self, name):
        return self._table

    def close(self):
        self.closed = True


class EncodeSymbolStateTest(unittest.TestCase):
    def test_encodes_symbol_state_with_kafka_time_version(self):
        row = {
            "symbol": " btcusdt ",
            "exchange_close_time_ms": 1700000000000,
            "last_price": 65000.25,
            "price_change_percent": 2.5,
            "quote_volume": 1000.0,
            "trade_count": 42,
            "snapshot_comparison_status": "compared",
            "poll_id": "poll-123",
            "poll_received_at": "2026-11-20T13:13:18.393+01:00",
            "response_bytes": 1913232,
            "source_message_key": "poll-123",
            "kafka_timestamp_ms": 1795190000000,
            "kafka_partition": 1,
            "kafka_offset": 41,
        }

        row_key, values, timestamp = encode_symbol_state(row)

        self.assertEqual(row_key, b"BTCUSDT")
        self.assertEqual(timestamp, 1795190000000)
        self.assertEqual(values[b"latest:last_price"], b"65000.25")
        self.assertEqual(values[b"latest:response_bytes"], b"1913232")
        self.assertEqual(values[b"latest:snapshot_interval_seconds"], b"")
        self.assertEqual(values[b"latest:poll_id"], b"poll-123")

    def test_replayed_row_encodes_identically(self):
        row = {
            "symbol": "BTCUSDT",
            "exchange_close_time_ms": 1700000000000,
            "kafka_timestamp_ms": 1795190000000,
            "last_price": 65000.25,
        }

        self.assertEqual(encode_symbol_state(row), encode_symbol_state(row))

    def test_rejects_missing_symbol_or_close_time(self):
        with self.assertRaisesRegex(ValueError, "missing symbol"):
            encode_symbol_state({"exchange_close_time_ms": 1700000000000})
        with self.assertRaisesRegex(ValueError, "missing close time"):
            encode_symbol_state({"symbol": "BTCUSDT"})
        with self.assertRaisesRegex(ValueError, "missing Kafka time"):
            encode_symbol_state(
                {
                    "symbol": "BTCUSDT",
                    "exchange_close_time_ms": 1700000000000,
                }
            )


class HBaseStateWriterRetryTest(unittest.TestCase):
    SAMPLE_ROW = {
        "symbol": "BTCUSDT",
        "exchange_close_time_ms": 1700000000000,
        "kafka_timestamp_ms": 1795190000000,
        "last_price": 65000.25,
    }

    def test_reconnects_and_retries_after_transient_broken_pipe(self):
        broken_table = _FakeTable(fail_rows_with=BrokenPipeError("broken pipe"))
        healthy_table = _FakeTable()
        connections = [_FakeConnection(broken_table), _FakeConnection(healthy_table)]
        created = []
        sleeps = []

        def factory(**kwargs):
            conn = connections[len(created)]
            created.append(conn)
            return conn

        writer = HBaseStateWriter(
            host="127.0.0.1",
            max_retries=2,
            retry_backoff_seconds=0.5,
            connection_factory=factory,
            sleep_fn=sleeps.append,
        )

        written = writer.write([self.SAMPLE_ROW])

        self.assertEqual(written, 1)
        self.assertEqual(len(created), 2)
        self.assertTrue(created[0].closed)
        self.assertFalse(created[1].closed)
        self.assertEqual(sleeps, [0.5])
        self.assertEqual(len(healthy_table.puts), 1)
        writer.close()
        self.assertTrue(created[1].closed)

    def test_stops_after_bounded_retries_when_thrift_stays_down(self):
        created = []
        sleeps = []

        def factory(**kwargs):
            conn = _FakeConnection(
                _FakeTable(fail_rows_with=BrokenPipeError("still broken"))
            )
            created.append(conn)
            return conn

        writer = HBaseStateWriter(
            host="127.0.0.1",
            max_retries=2,
            retry_backoff_seconds=0.5,
            connection_factory=factory,
            sleep_fn=sleeps.append,
        )

        with self.assertRaises(BrokenPipeError):
            writer.write([self.SAMPLE_ROW])

        self.assertEqual(len(created), 3)
        self.assertEqual(sleeps, [0.5, 1.0])
        self.assertTrue(all(conn.closed for conn in created))

    def test_does_not_retry_non_transport_validation_errors(self):
        created = []
        sleeps = []

        def factory(**kwargs):
            conn = _FakeConnection(_FakeTable())
            created.append(conn)
            return conn

        writer = HBaseStateWriter(
            host="127.0.0.1",
            max_retries=2,
            retry_backoff_seconds=0.5,
            connection_factory=factory,
            sleep_fn=sleeps.append,
        )

        with self.assertRaises(ValueError):
            writer.write([{"symbol": ""}])

        self.assertEqual(len(created), 1)
        self.assertEqual(sleeps, [])


class HBaseBaselineStoreTest(unittest.TestCase):
    SAMPLE_BASELINE = {
        "symbol": " ethusdt ",
        "sample_count": 120,
        "median_price_return_pct": 0.05,
        "mad_price_return_pct": 0.12,
        "mean_price_return_pct": 0.06,
        "std_price_return_pct": 0.25,
        "p95_abs_return_pct": 0.60,
        "median_volume_rate": 1500.5,
        "mad_volume_rate": 320.0,
        "median_trade_rate": 12.2,
        "mad_trade_rate": 3.1,
        "median_quote_volume_24h": 45000000.0,
        "mad_quote_volume_24h": 5000000.0,
        "first_close_time_ms": 1795600000000,
        "last_close_time_ms": 1796700000000,
        "computed_at_ms": 1796745000000,
    }

    def test_encodes_and_decodes_baseline_round_trip(self):
        row_key, cells, ts = encode_symbol_baseline(self.SAMPLE_BASELINE)
        decoded = decode_symbol_baseline(row_key, cells)

        self.assertEqual(row_key, b"ETHUSDT")
        self.assertEqual(ts, 1796745000000)
        self.assertEqual(decoded["symbol"], "ETHUSDT")
        self.assertEqual(decoded["sample_count"], 120)
        self.assertAlmostEqual(decoded["mad_price_return_pct"], 0.12)
        self.assertAlmostEqual(decoded["median_volume_rate"], 1500.5)
        self.assertEqual(decoded["computed_at_ms"], 1796745000000)

    def test_write_and_read_baselines_with_stale_guard(self):
        shared_store = {}
        table = _FakeTable(store=shared_store)
        store = HBaseBaselineStore(
            host="127.0.0.1",
            connection_factory=lambda **kw: _FakeConnection(table),
        )

        self.assertEqual(store.write([self.SAMPLE_BASELINE]), 1)
        # Older baseline recomputation must be skipped
        stale = dict(self.SAMPLE_BASELINE, computed_at_ms=1796700000000, sample_count=50)
        self.assertEqual(store.write([stale]), 0)

        fetched = store.read(["ethusdt"])
        self.assertIn("ETHUSDT", fetched)
        self.assertEqual(fetched["ETHUSDT"]["sample_count"], 120)

        all_rows = store.read()
        self.assertEqual(list(all_rows.keys()), ["ETHUSDT"])

    def test_baseline_store_retries_on_broken_pipe(self):
        shared_store = {}
        conns = [
            _FakeConnection(_FakeTable(fail_rows_with=BrokenPipeError("drop"))),
            _FakeConnection(_FakeTable(store=shared_store)),
        ]
        idx = {"n": 0}
        sleeps = []

        def factory(**kwargs):
            conn = conns[idx["n"]]
            idx["n"] += 1
            return conn

        store = HBaseBaselineStore(
            host="127.0.0.1",
            max_retries=1,
            retry_backoff_seconds=0.25,
            connection_factory=factory,
            sleep_fn=sleeps.append,
        )
        self.assertEqual(store.write([self.SAMPLE_BASELINE]), 1)
        self.assertEqual(sleeps, [0.25])


class HBaseAnomalyWriterTest(unittest.TestCase):
    def test_reverse_timestamp_row_key_orders_newest_first(self):
        older = make_anomaly_row_key(1796700000000, "BTCUSDT", "aaa")
        newer = make_anomaly_row_key(1796745000000, "BTCUSDT", "bbb")

        self.assertLess(newer, older)
        self.assertIn(b"#BTCUSDT#bbb", newer)

    def test_encodes_decodes_and_scans_recent_anomalies(self):
        shared_store = {}
        table = _FakeTable(store=shared_store)
        writer = HBaseAnomalyWriter(
            host="127.0.0.1",
            connection_factory=lambda **kw: _FakeConnection(table),
        )

        older_event = {
            "anomaly_id": "old1",
            "symbol": "btcusdt",
            "detected_at_ms": 1796700000000,
            "exchange_close_time_ms": 1796699990000,
            "anomaly_type": "market_spike",
            "severity": "MEDIUM",
            "anomaly_score": 4.2,
            "price_return_zscore": 4.2,
            "model_name": "modified_zscore",
            "suspicious_domains": [],
        }
        newer_event = {
            "anomaly_id": "new1",
            "symbol": "SOLUSDT",
            "detected_at_ms": 1796745000000,
            "exchange_close_time_ms": 1796744990000,
            "anomaly_type": "correlated_scam_campaign",
            "severity": "HIGH",
            "anomaly_score": 8.9,
            "price_return_zscore": 6.1,
            "volume_rate_zscore": 5.4,
            "cert_spike_score": 3.8,
            "model_name": "isolation_forest+cert_join",
            "poll_id": "poll-999",
            "suspicious_domains": ["solana-airdrop-crypto.xyz", "sol-claim-crypto.com"],
            "details": "Correlated spike",
        }

        self.assertEqual(writer.write([older_event, newer_event]), 2)
        recent = writer.scan_recent(limit=2)

        self.assertEqual(len(recent), 2)
        self.assertEqual(recent[0]["symbol"], "SOLUSDT")
        self.assertEqual(recent[0]["severity"], "high")
        self.assertEqual(
            recent[0]["suspicious_domains"],
            ["solana-airdrop-crypto.xyz", "sol-claim-crypto.com"],
        )
        self.assertEqual(recent[1]["symbol"], "BTCUSDT")

    def test_encode_anomaly_round_trip(self):
        row_key, cells, ts = encode_anomaly_event(
            {
                "anomaly_id": "evt1",
                "symbol": "ETHUSDT",
                "detected_at_ms": 1796745000000,
                "anomaly_type": "market_spike",
                "severity": "critical",
                "anomaly_score": 9.5,
                "suspicious_domains": ["eth-crypto-claim.io"],
            }
        )
        decoded = decode_anomaly_event(row_key, cells)
        self.assertEqual(ts, 1796745000000)
        self.assertEqual(decoded["symbol"], "ETHUSDT")
        self.assertEqual(decoded["anomaly_score"], 9.5)
        self.assertEqual(decoded["suspicious_domains"], ["eth-crypto-claim.io"])


if __name__ == "__main__":
    unittest.main()
