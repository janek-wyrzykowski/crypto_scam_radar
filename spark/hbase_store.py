"""Batch writes of compact Binance per-symbol state to HBase over Thrift."""

from __future__ import annotations

from datetime import datetime
import time
from typing import Any, Callable, Iterable, Mapping

import happybase

try:
    from thriftpy2.transport import TTransportException

    RETRYABLE_ERRORS: tuple[type[BaseException], ...] = (
        OSError,
        EOFError,
        TTransportException,
    )
except ImportError:  # pragma: no cover - optional direct import
    RETRYABLE_ERRORS = (OSError, EOFError)


STATE_COLUMNS = (
    ("latest", "exchange_close_time_ms", "exchange_close_time_ms"),
    ("latest", "last_price", "last_price"),
    ("latest", "price_change_percent", "price_change_percent"),
    ("latest", "quote_volume", "quote_volume"),
    ("latest", "trade_count", "trade_count"),
    ("latest", "snapshot_interval_seconds", "snapshot_interval_seconds"),
    ("latest", "price_return_percent", "price_return_percent"),
    ("latest", "net_trade_count_delta", "net_trade_count_delta"),
    ("latest", "net_trade_count_per_second", "net_trade_count_per_second"),
    ("latest", "net_quote_volume_delta", "net_quote_volume_delta"),
    ("latest", "net_quote_volume_per_second", "net_quote_volume_per_second"),
    ("latest", "snapshot_comparison_status", "snapshot_comparison_status"),
    ("latest", "poll_id", "poll_id"),
    ("latest", "poll_received_at", "poll_received_at"),
    ("latest", "response_bytes", "response_bytes"),
    ("latest", "source_message_key", "source_message_key"),
    ("latest", "kafka_timestamp", "kafka_timestamp"),
    ("meta", "kafka_timestamp_ms", "kafka_timestamp_ms"),
    ("latest", "kafka_partition", "kafka_partition"),
    ("latest", "kafka_offset", "kafka_offset"),
)


def encode_symbol_state(
    row: Mapping[str, Any],
) -> tuple[bytes, dict[bytes, bytes], int]:
    """Encode one normalized ticker row and its stable Kafka cell timestamp."""
    symbol = str(row.get("symbol") or "").strip().upper()
    if not symbol:
        raise ValueError("HBase symbol-state row is missing symbol")

    close_time = row.get("exchange_close_time_ms")
    if close_time is None:
        raise ValueError(f"HBase symbol-state row for {symbol} is missing close time")
    close_time = int(close_time)
    if close_time <= 0:
        raise ValueError(f"HBase symbol-state row for {symbol} has invalid close time")

    kafka_timestamp = row.get("kafka_timestamp_ms")
    if kafka_timestamp is None:
        raise ValueError(f"HBase symbol-state row for {symbol} is missing Kafka time")
    kafka_timestamp = int(kafka_timestamp)
    if kafka_timestamp <= 0:
        raise ValueError(f"HBase symbol-state row for {symbol} has invalid Kafka time")

    values = {}
    for family, qualifier, field in STATE_COLUMNS:
        value = row.get(field)
        if isinstance(value, datetime):
            value = value.isoformat()
        encoded = "" if value is None else str(value)
        values[f"{family}:{qualifier}".encode("utf-8")] = encoded.encode("utf-8")

    return symbol.encode("utf-8"), values, kafka_timestamp


class HBaseStateWriter:
    """Bulk-upsert latest accepted state with replay, stale-row, and retry guards."""

    def __init__(
        self,
        host: str,
        port: int = 9090,
        table_name: str = "crypto_scam_radar:symbol_state",
        batch_size: int = 10000,
        max_retries: int = 2,
        retry_backoff_seconds: float = 0.5,
        timeout_ms: int = 10000,
        connection_factory: Callable[..., Any] = happybase.Connection,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if not host.strip():
            raise ValueError("HBase Thrift host must not be empty")
        if not 1 <= port <= 65535:
            raise ValueError("HBase Thrift port must be between 1 and 65535")
        if not table_name.strip():
            raise ValueError("HBase table name must not be empty")
        if batch_size < 1:
            raise ValueError("HBase batch size must be positive")
        if max_retries < 0:
            raise ValueError("HBase max retries must be zero or greater")
        if retry_backoff_seconds < 0:
            raise ValueError("HBase retry backoff must be zero or greater")
        if timeout_ms < 1:
            raise ValueError("HBase timeout must be positive")

        self._host = host
        self._port = port
        self._table_name = table_name
        self._encoded_table_name = table_name.encode("utf-8")
        self._batch_size = batch_size
        self._max_retries = max_retries
        self._retry_backoff_seconds = retry_backoff_seconds
        self._timeout_ms = timeout_ms
        self._connection_factory = connection_factory
        self._sleep = sleep_fn
        self._connection = None
        self._table = None
        self._connect(verify_table=True)

    def _connect(self, verify_table: bool = False) -> None:
        connection = self._connection_factory(
            host=self._host, port=self._port, timeout=self._timeout_ms
        )
        if verify_table:
            existing_tables = set(connection.tables())
            if self._encoded_table_name not in existing_tables:
                connection.close()
                raise RuntimeError(
                    f"HBase table {self._table_name!r} does not exist; create it "
                    "before starting the Spark stream"
                )
        self._connection = connection
        self._table = connection.table(self._encoded_table_name)

    def _close_quietly(self) -> None:
        if self._connection is not None:
            try:
                self._connection.close()
            except Exception:
                pass
            self._connection = None
            self._table = None

    def _write_updates(
        self, updates: dict[bytes, tuple[dict[bytes, bytes], int, int]]
    ) -> int:
        existing_rows = dict(
            self._table.rows(
                list(updates),
                columns=[
                    b"latest:exchange_close_time_ms",
                    b"meta:kafka_timestamp_ms",
                ],
            )
        )
        timestamp_groups = {}
        for row_key, (values, timestamp, close_time) in updates.items():
            existing = existing_rows.get(row_key, {})
            existing_close_time = existing.get(b"latest:exchange_close_time_ms")
            existing_kafka_timestamp = existing.get(b"meta:kafka_timestamp_ms")
            if existing_close_time and int(existing_close_time) >= close_time:
                continue
            if existing_kafka_timestamp and int(existing_kafka_timestamp) >= timestamp:
                continue
            timestamp_groups.setdefault(timestamp, []).append((row_key, values))

        count = 0
        for timestamp, group in timestamp_groups.items():
            # HappyBase assigns one HBase cell timestamp per batch. Kafka
            # timestamps are shared by records from the same NiFi poll.
            with self._table.batch(
                timestamp=timestamp, batch_size=self._batch_size
            ) as batch:
                for row_key, values in group:
                    batch.put(row_key, values)
                    count += 1
        return count

    def write(self, rows: Iterable[Mapping[str, Any]]) -> int:
        """Bulk-upsert newer symbol states; reconnects with bounded retries."""
        updates = {}
        for row in rows:
            record = row.asDict(recursive=False) if hasattr(row, "asDict") else row
            row_key, values, timestamp = encode_symbol_state(record)
            close_time = int(values[b"latest:exchange_close_time_ms"])
            current = updates.get(row_key)
            if current is None or close_time > current[2]:
                updates[row_key] = (values, timestamp, close_time)

        if not updates:
            return 0

        for attempt in range(self._max_retries + 1):
            try:
                if self._table is None:
                    self._connect(verify_table=False)
                return self._write_updates(updates)
            except RETRYABLE_ERRORS:
                self._close_quietly()
                if attempt >= self._max_retries:
                    raise
                delay = self._retry_backoff_seconds * (2**attempt)
                if delay > 0:
                    self._sleep(delay)
        return 0  # pragma: no cover - loop always returns or raises

    def close(self) -> None:
        self._close_quietly()
