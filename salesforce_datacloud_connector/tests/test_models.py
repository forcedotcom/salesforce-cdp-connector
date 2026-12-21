"""Tests for API models."""

import datetime
import io
from decimal import Decimal

import nanoarrow as na
import pyarrow as pa
import pytest

from salesforce_datacloud_connector.api.models import (
    ColumnMetadata,
    QueryResponse,
    QueryStatus,
    _decode_signed_decimal_column,
)
from salesforce_datacloud_connector.exceptions import DataError, Error, NotSupportedError

from ._arrow_fixtures import build_arrow_ipc_bytes, build_arrow_ipc_bytes_multi_batch, nanoarrow_field_for


def test_query_status_from_dict_normalizes_running_or_unspecified():
    """Test that RUNNING_OR_UNSPECIFIED is normalized to RUNNING."""
    data = {
        "queryId": "MTAuMjQuMTIzLjE5NDo3NDg0_cb6991ab",
        "completionStatus": "RUNNING_OR_UNSPECIFIED",
        "progress": 0.5,
        "rowCount": 0,
        "chunkCount": 0,
        "expirationTime": "2025-09-26T10:55:07.438Z",
        "executionStats": {"wallClockTime": 1.122854338, "rowsProcessed": 5},
    }

    status = QueryStatus.from_dict(data)

    assert status.completion_status == "RUNNING"
    assert status.query_id == "MTAuMjQuMTIzLjE5NDo3NDg0_cb6991ab"
    assert status.progress == 0.5
    assert not status.is_complete()


def test_query_status_recognizes_results_produced():
    """Test that RESULTS_PRODUCED is recognized as complete."""
    data = {
        "queryId": "q123",
        "completionStatus": "RESULTS_PRODUCED",
        "progress": 1.0,
        "rowCount": 5,
        "chunkCount": 1,
    }

    status = QueryStatus.from_dict(data)

    assert status.is_complete()
    assert not status.is_running()


def test_query_status_recognizes_finished():
    """Test that FINISHED is recognized as complete."""
    data = {
        "queryId": "q456",
        "completionStatus": "FINISHED",
        "progress": 1.0,
        "rowCount": 10,
        "chunkCount": 1,
    }

    status = QueryStatus.from_dict(data)

    assert status.is_complete()


# --- Arrow output format (v3 Accept: application/vnd.apache.arrow.stream) ---


def test_column_metadata_from_arrow_field_varchar():
    """Test that a nullable Arrow string field maps to varchar."""
    field = nanoarrow_field_for(pa.field("name", pa.string(), nullable=True))
    col = ColumnMetadata.from_arrow_field(field)

    assert col.name == "name"
    assert col.type == "varchar"
    assert col.nullable is True
    assert col.precision is None
    assert col.scale is None


def test_column_metadata_from_arrow_field_decimal_carries_precision_scale():
    """Test that decimal128 maps to numeric with precision/scale preserved."""
    field = nanoarrow_field_for(pa.field("amount", pa.decimal128(10, 3), nullable=False))
    col = ColumnMetadata.from_arrow_field(field)

    assert col.type == "numeric"
    assert col.nullable is False
    assert col.precision == 10
    assert col.scale == 3


def test_column_metadata_from_arrow_field_int64_is_bigint():
    """Test that int64 maps to bigint (not integer)."""
    field = nanoarrow_field_for(pa.field("id", pa.int64(), nullable=False))
    col = ColumnMetadata.from_arrow_field(field)
    assert col.type == "bigint"


def test_column_metadata_from_arrow_field_int32_is_integer():
    """Test that int32 maps to integer."""
    field = nanoarrow_field_for(pa.field("count", pa.int32(), nullable=True))
    col = ColumnMetadata.from_arrow_field(field)
    assert col.type == "integer"


def test_column_metadata_from_arrow_field_int16_is_smallint():
    """Test that int16 maps to smallint, not integer -- confirmed live: a
    SMALLINT column physically arrives as Arrow INT16."""
    field = nanoarrow_field_for(pa.field("count", pa.int16(), nullable=True))
    col = ColumnMetadata.from_arrow_field(field)
    assert col.type == "smallint"


def test_column_metadata_from_arrow_field_uint32_is_oid():
    """Test that uint32 maps to oid, not bigint -- confirmed live: oid is
    Hyper's only unsigned type and is physically Arrow UINT32."""
    field = nanoarrow_field_for(pa.field("row_id", pa.uint32(), nullable=True))
    col = ColumnMetadata.from_arrow_field(field)
    assert col.type == "oid"


def test_column_metadata_from_arrow_field_binary_is_bytea():
    """Test that binary maps to bytea."""
    field = nanoarrow_field_for(pa.field("payload", pa.binary(), nullable=True))
    col = ColumnMetadata.from_arrow_field(field)
    assert col.type == "bytea"


def test_column_metadata_from_arrow_field_boolean():
    """Test that bool maps to bool."""
    field = nanoarrow_field_for(pa.field("active", pa.bool_(), nullable=True))
    col = ColumnMetadata.from_arrow_field(field)
    assert col.type == "bool"


def test_column_metadata_from_arrow_field_date32():
    """Test that date32 maps to date."""
    field = nanoarrow_field_for(pa.field("birthday", pa.date32(), nullable=True))
    col = ColumnMetadata.from_arrow_field(field)
    assert col.type == "date"


def test_column_metadata_from_arrow_field_time32():
    """Test that time32 maps to time."""
    field = nanoarrow_field_for(pa.field("start_time", pa.time32("ms"), nullable=True))
    col = ColumnMetadata.from_arrow_field(field)
    assert col.type == "time"


def test_column_metadata_from_arrow_field_time64():
    """Test that time64 maps to time, same as time32 (JDBC doesn't branch on bit width either)."""
    field = nanoarrow_field_for(pa.field("start_time", pa.time64("us"), nullable=True))
    col = ColumnMetadata.from_arrow_field(field)
    assert col.type == "time"


def test_column_metadata_from_arrow_field_timestamp_tz():
    """Test that a tz-aware timestamp maps to timestamptz."""
    field = nanoarrow_field_for(pa.field("created_at", pa.timestamp("us", tz="UTC"), nullable=True))
    col = ColumnMetadata.from_arrow_field(field)
    assert col.type == "timestamptz"


def test_column_metadata_from_arrow_field_timestamp_naive():
    """Test that a tz-naive timestamp maps to "timestamp", not "timestamptz"."""
    field = nanoarrow_field_for(pa.field("created_at", pa.timestamp("us"), nullable=True))
    col = ColumnMetadata.from_arrow_field(field)
    assert col.type == "timestamp"


def test_column_metadata_from_arrow_field_unsupported_type_raises():
    """Test that an Arrow type with no Data Cloud equivalent (e.g. a struct)
    raises NotSupportedError instead of silently falling back to varchar."""
    field = nanoarrow_field_for(pa.field("s", pa.struct([pa.field("x", pa.int32())]), nullable=True))

    with pytest.raises(NotSupportedError, match="not supported"):
        ColumnMetadata.from_arrow_field(field)


@pytest.mark.parametrize("arrow_type", [pa.list_(pa.int32()), pa.large_list(pa.string())])
def test_column_metadata_from_arrow_field_list_maps_to_array(arrow_type):
    col = ColumnMetadata.from_arrow_field(nanoarrow_field_for(pa.field("tags", arrow_type, nullable=True)))
    assert col.type == "array"


def test_column_metadata_from_arrow_field_list_of_decimal_raises():
    """nanoarrow decodes nested decimals unsigned, so refuse them rather than return wrong values."""
    field = nanoarrow_field_for(pa.field("d", pa.list_(pa.list_(pa.decimal128(10, 2))), nullable=True))

    with pytest.raises(NotSupportedError, match="decimal"):
        ColumnMetadata.from_arrow_field(field)


def test_query_response_from_arrow_bytes_list_column():
    raw = build_arrow_ipc_bytes(
        [pa.field("a", pa.list_(pa.int32()), nullable=True)],
        [([1, 2],), (None,), ([],), ([3, None],)],
    )
    response = QueryResponse.from_arrow_bytes(raw)

    assert response.metadata[0].type == "array"
    assert response.data == [([1, 2],), (None,), ([],), ([3, None],)]


def test_column_metadata_from_arrow_field_float_and_double():
    """Test that float32/float64 map to float4/float8 respectively (the real
    v3 spec names for REAL/DOUBLE PRECISION)."""
    float_col = ColumnMetadata.from_arrow_field(nanoarrow_field_for(pa.field("f", pa.float32(), nullable=True)))
    double_col = ColumnMetadata.from_arrow_field(nanoarrow_field_for(pa.field("d", pa.float64(), nullable=True)))
    assert float_col.type == "float4"
    assert double_col.type == "float8"


def test_column_metadata_from_arrow_field_interval_month_day_nano():
    """Test that interval_month_day_nano maps to interval -- confirmed live:
    INTERVAL columns physically arrive as this Arrow type."""
    field = nanoarrow_field_for(pa.field("span", pa.month_day_nano_interval(), nullable=True))
    col = ColumnMetadata.from_arrow_field(field)
    assert col.type == "interval"


def test_query_response_from_arrow_bytes_basic_round_trip():
    """Test that an Arrow IPC stream round-trips to the expected shape."""
    fields = [
        pa.field("name", pa.string(), nullable=True),
        pa.field("age", pa.decimal128(10, 0), nullable=False),
    ]
    raw = build_arrow_ipc_bytes(fields, [("Alice", 30), ("Bob", 25)])

    response = QueryResponse.from_arrow_bytes(raw)

    assert len(response.metadata) == 2
    assert response.metadata[0].name == "name"
    assert response.metadata[0].type == "varchar"
    assert response.metadata[1].name == "age"
    assert response.metadata[1].type == "numeric"
    assert response.data == [("Alice", Decimal("30")), ("Bob", Decimal("25"))]
    assert response.returned_rows == 2
    assert response.status is None


def test_query_response_from_arrow_bytes_preserves_native_python_types():
    """Test that nanoarrow produces native Python types for each SQL type category."""
    fields = [
        pa.field("amount", pa.decimal128(10, 3), nullable=True),
        pa.field("ts", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("d", pa.date32(), nullable=True),
        pa.field("flag", pa.bool_(), nullable=True),
    ]
    ts = datetime.datetime(2025, 9, 26, 10, 55, 7, tzinfo=datetime.timezone.utc)
    d = datetime.date(2025, 9, 26)
    raw = build_arrow_ipc_bytes(fields, [(Decimal("123.456"), ts, d, True)])

    response = QueryResponse.from_arrow_bytes(raw)
    row = response.data[0]

    assert row[0] == Decimal("123.456")
    assert row[1] == ts
    assert row[2] == d
    assert row[3] is True


def test_query_response_from_arrow_bytes_nulls_become_none():
    """Test that NULL Arrow values convert to Python None regardless of column type."""
    fields = [
        pa.field("name", pa.string(), nullable=True),
        pa.field("age", pa.int64(), nullable=True),
    ]
    raw = build_arrow_ipc_bytes(fields, [(None, None)])

    response = QueryResponse.from_arrow_bytes(raw)

    assert response.data == [(None, None)]


def test_query_response_from_arrow_bytes_empty_result_keeps_schema():
    """Test that a zero-row IPC stream still yields metadata from the schema message."""
    fields = [pa.field("name", pa.string(), nullable=True)]
    raw = build_arrow_ipc_bytes(fields, [])

    response = QueryResponse.from_arrow_bytes(raw)

    assert response.data == []
    assert response.returned_rows == 0
    assert len(response.metadata) == 1
    assert response.metadata[0].name == "name"
    assert response.metadata[0].type == "varchar"


def test_query_response_from_arrow_bytes_concatenates_multiple_record_batches():
    """Test that a stream with more than one record batch (e.g. QS paginating
    one query's results across several write_batch() calls within a single
    IPC stream) yields every row, not just the first batch's."""
    fields = [pa.field("name", pa.string(), nullable=True), pa.field("age", pa.int64(), nullable=False)]
    raw = build_arrow_ipc_bytes_multi_batch(
        fields,
        [
            [("Alice", 30), ("Bob", 25)],
            [("Carol", 40)],
            [("Dave", 50), ("Eve", 60)],
        ],
    )

    response = QueryResponse.from_arrow_bytes(raw)

    assert response.returned_rows == 5
    assert response.data == [
        ("Alice", 30),
        ("Bob", 25),
        ("Carol", 40),
        ("Dave", 50),
        ("Eve", 60),
    ]


def test_query_response_from_arrow_bytes_zero_batches_keeps_schema():
    """Test that a stream with a schema but no record batches at all (not
    even an empty one) still yields metadata and zero rows."""
    fields = [pa.field("name", pa.string(), nullable=True)]
    raw = build_arrow_ipc_bytes_multi_batch(fields, [])

    response = QueryResponse.from_arrow_bytes(raw)

    assert response.data == []
    assert response.returned_rows == 0
    assert len(response.metadata) == 1
    assert response.metadata[0].name == "name"


def test_query_response_from_arrow_bytes_attaches_supplied_status():
    """Test that a status object passed in by the caller (parsed from the
    x-hyperdb-status header) is attached to the Arrow-parsed response."""
    fields = [pa.field("name", pa.string(), nullable=True)]
    raw = build_arrow_ipc_bytes(fields, [("Alice",)])
    status = QueryStatus.from_dict(
        {"queryId": "q1", "completionStatus": "FINISHED", "progress": 1.0, "rowCount": 1, "chunkCount": 1}
    )

    response = QueryResponse.from_arrow_bytes(raw, status=status)

    assert response.status is status
    assert response.status.query_id == "q1"


@pytest.mark.parametrize(
    "arrow_type, value",
    [
        (pa.decimal128(38, 0), Decimal("99999999999999999999999999999999999999")),
        (pa.decimal128(38, 0), Decimal("-99999999999999999999999999999999999999")),
        (pa.decimal128(38, 4), Decimal("1234567890123456789012345678.9012")),
        (pa.decimal128(38, 10), Decimal("-9999999999999999999999999999.9999999999")),
        (pa.decimal256(60, 2), Decimal("-123456789012345678901234567890123456789012345678.99")),
    ],
)
def test_query_response_from_arrow_bytes_wide_decimals_are_exact(arrow_type, value):
    """Values wider than the default 28-digit decimal context must not be rounded."""
    raw = build_arrow_ipc_bytes([pa.field("d", arrow_type)], [(value,)])

    assert QueryResponse.from_arrow_bytes(raw).data == [(value,)]


@pytest.mark.parametrize("arrow_type", [pa.decimal128(10, 2), pa.decimal128(38, 0), pa.decimal256(40, 2)])
def test_query_response_from_arrow_bytes_negative_decimals_keep_their_sign(arrow_type):
    """Negative decimals are stored as two's-complement integers; they must not
    be decoded as huge positive numbers."""
    scale = arrow_type.scale
    values = [Decimal("-123.45"), Decimal("-1"), Decimal("0"), Decimal("7.5"), None, Decimal("-0.01")]
    if scale == 0:
        values = [Decimal("-12345"), Decimal("-1"), Decimal("0"), Decimal("7"), None, Decimal("-99999999999999999999")]
    raw = build_arrow_ipc_bytes([pa.field("d", arrow_type)], [(v,) for v in values])

    response = QueryResponse.from_arrow_bytes(raw)

    assert [row[0] for row in response.data] == values


def test_query_response_from_arrow_bytes_negative_decimals_across_batches_and_columns():
    """Decimal columns are fixed up alongside other columns and across record batches."""
    fields = [pa.field("id", pa.int64()), pa.field("d", pa.decimal128(12, 3)), pa.field("s", pa.string())]
    batches = [
        [(1, Decimal("-1.500"), "a"), (2, Decimal("2.250"), "b")],
        [(3, None, "c"), (4, Decimal("-0.001"), "d")],
    ]
    raw = build_arrow_ipc_bytes_multi_batch(fields, batches)

    response = QueryResponse.from_arrow_bytes(raw)

    assert response.data == [
        (1, Decimal("-1.500"), "a"),
        (2, Decimal("2.250"), "b"),
        (3, None, "c"),
        (4, Decimal("-0.001"), "d"),
    ]


def test_query_response_from_arrow_bytes_decimal_nulls_come_from_each_batch():
    """Each record batch has its own validity bitmap: one with NULLs, one with
    none (so no bitmap at all), one of only NULLs, and an empty one."""
    fields = [pa.field("d", pa.decimal128(10, 2), nullable=True)]
    batches = [
        [(Decimal("-1.25"),), (None,), (Decimal("3.00"),)],
        [(Decimal("4.50"),), (Decimal("-0.01"),)],
        [(None,), (None,)],
        [],
        [(None,), (Decimal("-99999999.99"),)],
    ]
    raw = build_arrow_ipc_bytes_multi_batch(fields, batches)

    response = QueryResponse.from_arrow_bytes(raw)

    assert [row[0] for row in response.data] == [value for batch in batches for (value,) in batch]


@pytest.mark.parametrize("arrow_type, byte_width", [(pa.decimal128(10, 2), 16), (pa.decimal256(40, 2), 32)])
def test_decode_signed_decimal_column_starts_at_the_chunk_offset(arrow_type, byte_width):
    """A chunk can start part-way into its buffers (a sliced array); values and
    NULLs must both be read from that offset."""
    values = [Decimal("1.00"), None, Decimal("-2.50"), Decimal("3.25"), None, Decimal("-0.01")]
    column = na.Array(pa.array(values, arrow_type).slice(1, 4))
    assert [view.offset for view in column.iter_chunk_views()] == [1]

    assert _decode_signed_decimal_column(column, 2, byte_width) == values[1:5]


def test_query_response_from_arrow_bytes_rows_need_no_conversion():
    """Arrow decoding already yields final Python values, so the response tells
    the cursor not to convert them again."""
    raw = build_arrow_ipc_bytes([pa.field("n", pa.int64()), pa.field("s", pa.string())], [(1, "a")])

    response = QueryResponse.from_arrow_bytes(raw)

    assert response.needs_conversion is False
    assert type(response.data[0]) is tuple


def test_query_response_built_directly_needs_conversion():
    """Rows built any other way keep the cursor's per-value conversion."""
    response = QueryResponse(data=[["30"]], metadata=[ColumnMetadata(name="n", type="integer")], returned_rows=1)

    assert response.needs_conversion is True


def test_query_response_from_arrow_bytes_zero_columns_keeps_row_count():
    """A result with rows but no columns (SELECT FROM t) yields one empty tuple per row."""
    batch = pa.RecordBatch.from_struct_array(pa.array([{}] * 3, type=pa.struct([])))
    sink = io.BytesIO()
    with pa.ipc.new_stream(sink, batch.schema) as writer:
        writer.write_batch(batch)

    response = QueryResponse.from_arrow_bytes(sink.getvalue())

    assert response.data == [(), (), ()]
    assert response.returned_rows == 3
    assert response.metadata == []


def _ipc_bytes_with_raw_values(arrow_type, storage_type, value):
    """Arrow IPC bytes whose single value is written as raw storage, so it can be out of range for Python."""
    import io

    schema = pa.schema([pa.field("d", arrow_type)])
    array = pa.array([value], storage_type).view(arrow_type)
    sink = io.BytesIO()
    with pa.ipc.new_stream(sink, schema) as writer:
        writer.write_batch(pa.record_batch([array], schema=schema))
    return sink.getvalue()


@pytest.mark.parametrize(
    "arrow_type, storage_type, value",
    [
        (pa.date32(), pa.int32(), 3_000_000),  # far beyond year 9999
        (pa.timestamp("us"), pa.int64(), 2**62),
        (pa.timestamp("us", "UTC"), pa.int64(), -(2**62)),
    ],
)
def test_query_response_from_arrow_bytes_out_of_range_value_is_data_error(arrow_type, storage_type, value):
    """A date/timestamp Python cannot represent raises DataError (an Error), not a bare OverflowError."""
    raw = _ipc_bytes_with_raw_values(arrow_type, storage_type, value)

    with pytest.raises(DataError) as exc:
        QueryResponse.from_arrow_bytes(raw)

    assert isinstance(exc.value, Error)
