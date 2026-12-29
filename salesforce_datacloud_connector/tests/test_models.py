"""Tests for API models."""

import datetime
from decimal import Decimal

import pyarrow as pa
import pytest

from salesforce_datacloud_connector.api.models import (
    _ARROW_TYPE_TO_DATACLOUD_TYPE,
    ColumnMetadata,
    QueryResponse,
    QueryStatus,
)
from salesforce_datacloud_connector.exceptions import DataError, Error, NotSupportedError
from salesforce_datacloud_connector.types import DATACLOUD_TYPE_TO_OID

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
    assert response.data == [[[1, 2]], [None], [[]], [[3, None]]]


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


# Field metadata as Hyper sends it (read from Hyper's Arrow output): types with
# no Arrow type of their own carry "hyper:type", and length-bounded strings
# carry "hyper:max_string_length".
CHAR3 = {"hyper:type": "Char", "hyper:max_string_length": "3"}
CHAR1 = {"hyper:type": "Char1"}
JSON = {"hyper:type": "JSON"}
VARCHAR5 = {"hyper:max_string_length": "5"}
GEOGRAPHY = {"hyper:type": "Geography"}


@pytest.mark.parametrize(
    "arrow_type, metadata, expected_oid",
    [
        (pa.bool_(), None, 16),
        (pa.int16(), None, 21),
        (pa.int32(), None, 23),
        (pa.int64(), None, 20),
        (pa.uint32(), {"hyper:type": "Oid"}, 26),
        (pa.float32(), None, 700),
        (pa.float64(), None, 701),
        (pa.decimal128(5, 2), None, 1700),
        (pa.string(), None, 25),
        (pa.large_string(), None, 25),
        (pa.string(), VARCHAR5, 1043),
        (pa.string(), CHAR3, 1042),
        (pa.string(), CHAR1, 18),
        (pa.string(), JSON, 114),
        (pa.binary(), None, 17),
        (pa.binary(), GEOGRAPHY, 5003),
        (pa.date32(), None, 1082),
        (pa.time64("us"), None, 1083),
        (pa.timestamp("us"), None, 1114),
        (pa.timestamp("us", tz="UTC"), None, 1184),
        (pa.month_day_nano_interval(), None, 1186),
    ],
)
def test_column_metadata_from_arrow_field_type_oid(arrow_type, metadata, expected_oid):
    """type_oid is the id Hyper's pg_typeof() reports for the column."""
    field = nanoarrow_field_for(pa.field("c", arrow_type, nullable=True, metadata=metadata))
    assert ColumnMetadata.from_arrow_field(field).type_oid == expected_oid


@pytest.mark.parametrize(
    "element, expected_oid",
    [
        (pa.int32(), 1007),
        (pa.string(), 1009),
        (pa.field("item", pa.string(), metadata=VARCHAR5), 1015),
        (pa.field("item", pa.string(), metadata=CHAR3), 1014),
        (pa.field("item", pa.string(), metadata=CHAR1), 1002),
        (pa.field("item", pa.string(), metadata=JSON), 199),
        (pa.field("item", pa.binary(), metadata=GEOGRAPHY), 5004),
        (pa.timestamp("us", tz="UTC"), 1185),
    ],
)
def test_column_metadata_from_arrow_field_list_type_oid(element, expected_oid):
    """An array's type_oid is the array type of its element, read from the element's metadata."""
    field = nanoarrow_field_for(pa.field("tags", pa.list_(element), nullable=True))
    assert ColumnMetadata.from_arrow_field(field).type_oid == expected_oid


def test_column_metadata_from_arrow_field_large_list_type_oid():
    field = nanoarrow_field_for(pa.field("tags", pa.large_list(pa.int64()), nullable=True))
    assert ColumnMetadata.from_arrow_field(field).type_oid == 1016


def test_column_metadata_from_arrow_field_nested_list_raises():
    """Hyper has no multi-dimensional arrays, so a list of lists has no type id."""
    field = nanoarrow_field_for(pa.field("m", pa.list_(pa.list_(pa.int32())), nullable=True))
    with pytest.raises(NotSupportedError, match="nested list"):
        ColumnMetadata.from_arrow_field(field)


def test_column_metadata_from_arrow_field_list_of_unsupported_type_raises():
    field = nanoarrow_field_for(pa.field("s", pa.list_(pa.struct([pa.field("x", pa.int32())])), nullable=True))
    with pytest.raises(NotSupportedError, match="not supported"):
        ColumnMetadata.from_arrow_field(field)


def test_every_arrow_type_name_has_a_type_oid():
    names = set(_ARROW_TYPE_TO_DATACLOUD_TYPE.values()) | {"timestamp", "timestamptz"}
    assert names <= set(DATACLOUD_TYPE_TO_OID)


def test_query_response_from_arrow_bytes_carries_type_oid():
    raw = build_arrow_ipc_bytes(
        [
            pa.field("t", pa.string(), nullable=True),
            pa.field("c", pa.string(), nullable=True, metadata=CHAR1),
            pa.field("n", pa.int64(), nullable=True),
        ],
        [("a", "b", 1)],
    )
    response = QueryResponse.from_arrow_bytes(raw)

    assert [col.type_oid for col in response.metadata] == [25, 18, 20]
    assert response.data == [["a", "b", 1]]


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
    assert response.data == [["Alice", Decimal("30")], ["Bob", Decimal("25")]]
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

    assert response.data == [[None, None]]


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
        ["Alice", 30],
        ["Bob", 25],
        ["Carol", 40],
        ["Dave", 50],
        ["Eve", 60],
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

    assert QueryResponse.from_arrow_bytes(raw).data == [[value]]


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
        [1, Decimal("-1.500"), "a"],
        [2, Decimal("2.250"), "b"],
        [3, None, "c"],
        [4, Decimal("-0.001"), "d"],
    ]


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
