"""HBase Thrift storage clients for symbol state, batch baselines, and anomalies."""

from __future__ import annotations

from datetime import datetime
import json
import time
import uuid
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


DEFAULT_STATE_TABLE = "crypto_scam_radar:symbol_state"
DEFAULT_ANOMALY_TABLE = "crypto_scam_radar:anomaly_events"
MAX_EPOCH_MS = 9_999_999_999_999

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

BASELINE_COLUMNS: tuple[tuple[str, type], ...] = (
    ("sample_count", int),
    ("median_price_return_pct", float),
    ("mad_price_return_pct", float),
    ("mean_price_return_pct", float),
    ("std_price_return_pct", float),
    ("p95_abs_return_pct", float),
    ("median_volume_rate", float),
    ("mad_volume_rate", float),
    ("median_trade_rate", float),
    ("mad_trade_rate", float),
    ("median_quote_volume_24h", float),
    ("mad_quote_volume_24h", float),
    ("first_close_time_ms", int),
    ("last_close_time_ms", int),
    ("computed_at_ms", int),
)

ANOMALY_SIGNAL_COLUMNS: tuple[tuple[str, type], ...] = (
    ("anomaly_type", str),
    ("severity", str),
    ("anomaly_score", float),
    ("price_return_zscore", float),
    ("volume_rate_zscore", float),
    ("trade_rate_zscore", float),
    ("cert_spike_score", float),
    ("model_name", str),
)

ANOMALY_SOURCE_COLUMNS: tuple[tuple[str, type], ...] = (
    ("symbol", str),
    ("detected_at_ms", int),
    ("exchange_close_time_ms", int),
    ("poll_id", str),
    ("suspicious_domains", list),
    ("details", str),
)


def _row_to_dict(row: Any) -> Mapping[str, Any]:
    return row.asDict(recursive=False) if hasattr(row, "asDict") else row


def _encode_scalar(value: Any) -> bytes:
    if value is None:
        return b""
    if isinstance(value, datetime):
        value = value.isoformat()
    elif isinstance(value, (list, dict)):
        value = json.dumps(value, separators=(",", ":"))
    return str(value).encode("utf-8")


def _decode_scalar(raw: bytes | None, target_type: type) -> Any:
    if raw is None or raw == b"":
        return None
    text = raw.decode("utf-8")
    if target_type is list:
        return json.loads(text)
    return target_type(text)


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
        values[f"{family}:{qualifier}".encode("utf-8")] = _encode_scalar(row.get(field))

    return symbol.encode("utf-8"), values, kafka_timestamp


def encode_symbol_baseline(
    row: Mapping[str, Any],
) -> tuple[bytes, dict[bytes, bytes], int]:
    """Encode one batch-computed per-symbol baseline row for the baseline CF."""
    symbol = str(row.get("symbol") or "").strip().upper()
    if not symbol:
        raise ValueError("HBase baseline row is missing symbol")

    sample_count = row.get("sample_count")
    if sample_count is None or int(sample_count) < 1:
        raise ValueError(f"HBase baseline row for {symbol} has invalid sample_count")

    computed_at_ms = row.get("computed_at_ms")
    if computed_at_ms is None or int(computed_at_ms) <= 0:
        raise ValueError(
            f"HBase baseline row for {symbol} has invalid computed_at_ms"
        )
    computed_at_ms = int(computed_at_ms)

    values = {}
    for field, _field_type in BASELINE_COLUMNS:
        values[f"baseline:{field}".encode("utf-8")] = _encode_scalar(row.get(field))

    return symbol.encode("utf-8"), values, computed_at_ms


def decode_symbol_baseline(
    row_key: bytes, cells: Mapping[bytes, bytes]
) -> dict[str, Any]:
    """Decode one HBase baseline CF row into a typed Python dictionary."""
    result: dict[str, Any] = {"symbol": row_key.decode("utf-8")}
    for field, field_type in BASELINE_COLUMNS:
        key = f"baseline:{field}".encode("utf-8")
        result[field] = _decode_scalar(cells.get(key), field_type)
    return result


def make_anomaly_row_key(
    detected_at_ms: int,
    symbol: str,
    anomaly_id: str | None = None,
) -> bytes:
    """Build a reverse-timestamp RowKey so HBase scans return newest alerts first."""
    ts = int(detected_at_ms)
    if ts <= 0 or ts > MAX_EPOCH_MS:
        raise ValueError("Anomaly detected_at_ms must be a positive epoch millisecond")
    clean_symbol = str(symbol or "").strip().upper()
    if not clean_symbol:
        raise ValueError("Anomaly event is missing symbol")
    suffix = (anomaly_id or uuid.uuid4().hex[:8]).strip()
    if not suffix:
        raise ValueError("Anomaly identifier suffix must not be empty")
    reverse_ts = MAX_EPOCH_MS - ts
    return f"{reverse_ts:013d}#{clean_symbol}#{suffix}".encode("utf-8")


def encode_anomaly_event(
    row: Mapping[str, Any],
) -> tuple[bytes, dict[bytes, bytes], int]:
    """Encode one detected anomaly alert for crypto_scam_radar:anomaly_events."""
    symbol = str(row.get("symbol") or "").strip().upper()
    if not symbol:
        raise ValueError("HBase anomaly event is missing symbol")

    detected_at_ms = row.get("detected_at_ms")
    if detected_at_ms is None or int(detected_at_ms) <= 0:
        raise ValueError(f"HBase anomaly event for {symbol} has invalid detected_at_ms")
    detected_at_ms = int(detected_at_ms)

    anomaly_type = str(row.get("anomaly_type") or "").strip()
    if not anomaly_type:
        raise ValueError(f"HBase anomaly event for {symbol} is missing anomaly_type")

    severity = str(row.get("severity") or "").strip().lower()
    if not severity:
        raise ValueError(f"HBase anomaly event for {symbol} is missing severity")

    row_key = make_anomaly_row_key(
        detected_at_ms=detected_at_ms,
        symbol=symbol,
        anomaly_id=row.get("anomaly_id"),
    )

    values: dict[bytes, bytes] = {}
    for field, _field_type in ANOMALY_SIGNAL_COLUMNS:
        raw_val = severity if field == "severity" else row.get(field)
        values[f"signal:{field}".encode("utf-8")] = _encode_scalar(raw_val)
    for field, _field_type in ANOMALY_SOURCE_COLUMNS:
        if field == "symbol":
            raw_val = symbol
        elif field == "detected_at_ms":
            raw_val = detected_at_ms
        elif field == "suspicious_domains":
            domains = row.get("suspicious_domains")
            raw_val = list(domains) if domains is not None else []
        else:
            raw_val = row.get(field)
        values[f"source:{field}".encode("utf-8")] = _encode_scalar(raw_val)

    return row_key, values, detected_at_ms


def decode_anomaly_event(
    row_key: bytes, cells: Mapping[bytes, bytes]
) -> dict[str, Any]:
    """Decode one HBase anomaly_events row into a typed Python dictionary."""
    result: dict[str, Any] = {"row_key": row_key.decode("utf-8")}
    for field, field_type in ANOMALY_SIGNAL_COLUMNS:
        result[field] = _decode_scalar(
            cells.get(f"signal:{field}".encode("utf-8")), field_type
        )
    for field, field_type in ANOMALY_SOURCE_COLUMNS:
        result[field] = _decode_scalar(
            cells.get(f"source:{field}".encode("utf-8")), field_type
        )
    return result


class _HBaseTableClient:
    """Shared HBase Thrift table client with bounded reconnect-and-retry logic."""

    def __init__(
        self,
        host: str,
        port: int = 9090,
        table_name: str = DEFAULT_STATE_TABLE,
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
                    "before starting the Spark job"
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

    def _run_with_retry(self, operation: Callable[[], Any]) -> Any:
        for attempt in range(self._max_retries + 1):
            try:
                if self._table is None:
                    self._connect(verify_table=False)
                return operation()
            except RETRYABLE_ERRORS:
                self._close_quietly()
                if attempt >= self._max_retries:
                    raise
                delay = self._retry_backoff_seconds * (2**attempt)
                if delay > 0:
                    self._sleep(delay)
        return None  # pragma: no cover - loop always returns or raises

    def close(self) -> None:
        self._close_quietly()


class HBaseStateWriter(_HBaseTableClient):
    """Bulk-upsert latest accepted state with replay, stale-row, and retry guards."""

    def __init__(
        self,
        host: str,
        port: int = 9090,
        table_name: str = DEFAULT_STATE_TABLE,
        batch_size: int = 10000,
        max_retries: int = 2,
        retry_backoff_seconds: float = 0.5,
        timeout_ms: int = 10000,
        connection_factory: Callable[..., Any] = happybase.Connection,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        super().__init__(
            host=host,
            port=port,
            table_name=table_name,
            batch_size=batch_size,
            max_retries=max_retries,
            retry_backoff_seconds=retry_backoff_seconds,
            timeout_ms=timeout_ms,
            connection_factory=connection_factory,
            sleep_fn=sleep_fn,
        )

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
        timestamp_groups: dict[int, list[tuple[bytes, dict[bytes, bytes]]]] = {}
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
        updates: dict[bytes, tuple[dict[bytes, bytes], int, int]] = {}
        for row in rows:
            row_key, values, timestamp = encode_symbol_state(_row_to_dict(row))
            close_time = int(values[b"latest:exchange_close_time_ms"])
            current = updates.get(row_key)
            if current is None or close_time > current[2]:
                updates[row_key] = (values, timestamp, close_time)

        if not updates:
            return 0
        return self._run_with_retry(lambda: self._write_updates(updates))


class HBaseBaselineStore(_HBaseTableClient):
    """Read and bulk-upsert per-symbol batch baselines in the baseline CF."""

    def __init__(
        self,
        host: str,
        port: int = 9090,
        table_name: str = DEFAULT_STATE_TABLE,
        batch_size: int = 10000,
        max_retries: int = 2,
        retry_backoff_seconds: float = 0.5,
        timeout_ms: int = 10000,
        connection_factory: Callable[..., Any] = happybase.Connection,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        super().__init__(
            host=host,
            port=port,
            table_name=table_name,
            batch_size=batch_size,
            max_retries=max_retries,
            retry_backoff_seconds=retry_backoff_seconds,
            timeout_ms=timeout_ms,
            connection_factory=connection_factory,
            sleep_fn=sleep_fn,
        )

    def _write_updates(
        self, updates: dict[bytes, tuple[dict[bytes, bytes], int]]
    ) -> int:
        existing_rows = dict(
            self._table.rows(list(updates), columns=[b"baseline:computed_at_ms"])
        )
        timestamp_groups: dict[int, list[tuple[bytes, dict[bytes, bytes]]]] = {}
        for row_key, (values, computed_at_ms) in updates.items():
            existing = existing_rows.get(row_key, {})
            existing_computed = existing.get(b"baseline:computed_at_ms")
            if existing_computed and int(existing_computed) > computed_at_ms:
                continue
            timestamp_groups.setdefault(computed_at_ms, []).append((row_key, values))

        count = 0
        for timestamp, group in timestamp_groups.items():
            with self._table.batch(
                timestamp=timestamp, batch_size=self._batch_size
            ) as batch:
                for row_key, values in group:
                    batch.put(row_key, values)
                    count += 1
        return count

    def write(self, rows: Iterable[Mapping[str, Any]]) -> int:
        """Bulk-upsert per-symbol baselines; ignores older recomputations."""
        updates: dict[bytes, tuple[dict[bytes, bytes], int]] = {}
        for row in rows:
            row_key, values, computed_at_ms = encode_symbol_baseline(_row_to_dict(row))
            current = updates.get(row_key)
            if current is None or computed_at_ms >= current[1]:
                updates[row_key] = (values, computed_at_ms)

        if not updates:
            return 0
        return self._run_with_retry(lambda: self._write_updates(updates))

    def read(
        self, symbols: Iterable[str] | None = None
    ) -> dict[str, dict[str, Any]]:
        """Read per-symbol baselines for specific symbols or all rows."""
        if symbols is not None:
            keys = sorted(
                {
                    str(symbol).strip().upper().encode("utf-8")
                    for symbol in symbols
                    if str(symbol).strip()
                }
            )
            if not keys:
                return {}

            def _fetch_keys() -> list[tuple[bytes, dict[bytes, bytes]]]:
                return list(self._table.rows(keys, columns=[b"baseline"]))

            raw_rows = self._run_with_retry(_fetch_keys)
        else:
            def _scan_all() -> list[tuple[bytes, dict[bytes, bytes]]]:
                return list(self._table.scan(columns=[b"baseline"]))

            raw_rows = self._run_with_retry(_scan_all)

        baselines: dict[str, dict[str, Any]] = {}
        for row_key, cells in raw_rows:
            if not cells:
                continue
            decoded = decode_symbol_baseline(row_key, cells)
            baselines[decoded["symbol"]] = decoded
        return baselines


class HBaseAnomalyWriter(_HBaseTableClient):
    """Write and scan recent anomaly alerts in crypto_scam_radar:anomaly_events."""

    def __init__(
        self,
        host: str,
        port: int = 9090,
        table_name: str = DEFAULT_ANOMALY_TABLE,
        batch_size: int = 1000,
        max_retries: int = 2,
        retry_backoff_seconds: float = 0.5,
        timeout_ms: int = 10000,
        connection_factory: Callable[..., Any] = happybase.Connection,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        super().__init__(
            host=host,
            port=port,
            table_name=table_name,
            batch_size=batch_size,
            max_retries=max_retries,
            retry_backoff_seconds=retry_backoff_seconds,
            timeout_ms=timeout_ms,
            connection_factory=connection_factory,
            sleep_fn=sleep_fn,
        )

    def _write_events(
        self, encoded: list[tuple[bytes, dict[bytes, bytes], int]]
    ) -> int:
        timestamp_groups: dict[int, list[tuple[bytes, dict[bytes, bytes]]]] = {}
        for row_key, values, detected_at_ms in encoded:
            timestamp_groups.setdefault(detected_at_ms, []).append((row_key, values))

        count = 0
        for timestamp, group in timestamp_groups.items():
            with self._table.batch(
                timestamp=timestamp, batch_size=self._batch_size
            ) as batch:
                for row_key, values in group:
                    batch.put(row_key, values)
                    count += 1
        return count

    def write(self, events: Iterable[Mapping[str, Any]]) -> int:
        """Bulk-write anomaly alerts using reverse-timestamp RowKeys."""
        encoded = [encode_anomaly_event(_row_to_dict(event)) for event in events]
        if not encoded:
            return 0
        return self._run_with_retry(lambda: self._write_events(encoded))

    def scan_recent(self, limit: int = 50) -> list[dict[str, Any]]:
        """Return up to `limit` newest alerts ordered by reverse timestamp."""
        if limit < 1:
            raise ValueError("Scan limit must be positive")

        def _scan() -> list[tuple[bytes, dict[bytes, bytes]]]:
            return list(self._table.scan(limit=limit))

        raw_rows = self._run_with_retry(_scan)
        return [decode_anomaly_event(row_key, cells) for row_key, cells in raw_rows]
