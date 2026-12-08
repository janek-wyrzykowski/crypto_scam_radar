import unittest

from spark.hbase_store import HBaseStateWriter, encode_symbol_state


class _FakeBatch:
    def __init__(self, puts, fail_with=None):
        self._puts = puts
        self._fail_with = fail_with

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc_type is None and self._fail_with is not None:
            raise self._fail_with
        return False

    def put(self, row_key, values):
        self._puts.append((row_key, values))


class _FakeTable:
    def __init__(self, fail_rows_with=None, fail_batch_with=None, existing=None):
        self._fail_rows_with = fail_rows_with
        self._fail_batch_with = fail_batch_with
        self._existing = existing or []
        self.puts = []

    def rows(self, keys, columns=None):
        if self._fail_rows_with is not None:
            raise self._fail_rows_with
        return self._existing

    def batch(self, timestamp=None, batch_size=None):
        return _FakeBatch(self.puts, fail_with=self._fail_batch_with)


class _FakeConnection:
    def __init__(self, table, tables=(b"crypto_scam_radar:symbol_state",)):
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

        # 1 initial attempt + 2 retries = 3 connections, exponential backoff 0.5s, 1.0s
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
