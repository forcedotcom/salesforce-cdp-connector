"""
Data models for Salesforce Data Cloud Query API responses.

These models represent the structure of API responses from the Query API endpoints.
"""

from dataclasses import dataclass
from decimal import Decimal
from typing import Any, List, Optional, Tuple

import nanoarrow as na

from ..exceptions import DataError, NotSupportedError
from ..types import (
    BPCHAR_OID,
    CHAR1_OID,
    DATACLOUD_TYPE_TO_OID,
    GEOGRAPHY_OID,
    JSON_OID,
    TEXT_OID,
    array_type_oid,
)


@dataclass
class QueryStatus:
    """
    Status information for a query.

    Attributes:
        query_id: Unique identifier for the query
        completion_status: Status of query execution (Running, ResultsProduced, Finished, etc.)
        progress: Progress percentage (0.0 to 1.0)
        row_count: Total number of rows in the result set
        chunk_count: Number of chunks the results are divided into
        expiration_time: When the query results expire (if applicable)
    """

    query_id: str
    completion_status: str
    progress: float
    row_count: int
    chunk_count: int
    expiration_time: Optional[str] = None

    @classmethod
    def from_dict(cls, data: dict) -> "QueryStatus":
        """
        Create QueryStatus from API response dictionary.

        Args:
            data: Status dictionary from API response (v3: from x-hyperdb-status header)

        Returns:
            QueryStatus instance
        """
        completion_status = data.get("completionStatus", "")

        # Normalize v3 enum: RUNNING_OR_UNSPECIFIED → RUNNING
        if completion_status.upper() == "RUNNING_OR_UNSPECIFIED":
            completion_status = "RUNNING"

        return cls(
            query_id=data.get("queryId", ""),
            completion_status=completion_status,
            progress=data.get("progress", 0.0),
            row_count=data.get("rowCount", 0),
            chunk_count=data.get("chunkCount", 0),
            expiration_time=data.get("expirationTime"),
        )

    def is_complete(self) -> bool:
        """
        Check if the query has completed execution.

        The completion status is case-insensitive and may use different formats:
        - "ResultsProduced" or "RESULTSPRODUCED" or "RESULTS_PRODUCED"
        - "Finished" or "FINISHED"

        Returns:
            True if query is complete, False otherwise
        """
        status_upper = self.completion_status.upper().replace("_", "")
        return status_upper in ("RESULTSPRODUCED", "FINISHED")

    def is_running(self) -> bool:
        """
        Check if the query is still running.

        Returns:
            True if query is running, False otherwise
        """
        return not self.is_complete()


# Explicit Arrow type -> Data Cloud type vocabulary. These names are the real
# v3 JSON spec discriminators Query Service emits (HyperQueryV3Response.
# toV3SpecType: bool, smallint, integer, bigint, oid, float4, float8, numeric,
# varchar, bytea, json, date, time, timestamp, timestamptz, interval), not an
# invented vocabulary. cursor.description reports type ids instead (see
# _arrow_type_oid). Confirmed against a live Data Cloud org: CAST(... AS SMALLINT)/INTEGER/BIGINT/OID physically
# arrive as Arrow INT16/INT32/INT64/UINT32 respectively (oid is the only
# unsigned Hyper type -- it is not a wider bigint), REAL/DOUBLE PRECISION as
# Arrow FLOAT/DOUBLE, and INTERVAL as INTERVAL_MONTH_DAY_NANO.
#
# Deliberately exhaustive rather than an if/elif chain with a fallback: any
# nanoarrow na.Type not listed here is unsupported by the v3 Arrow output
# format and _arrow_type_to_datacloud_type() raises NotSupportedError for it,
# mirroring the JDBC driver's ArrowToHyperTypeMapper visitor, which the Java
# compiler forces to handle every ArrowType case explicitly. TIMESTAMP is
# handled separately below, since its mapping depends on field.timezone.
#
# text, varchar, char and json all arrive as Arrow STRING, so they share the
# name "varchar" and the str conversion. Hyper's field metadata still tells
# them apart; _arrow_type_oid() reads it for cursor.description's type_code.
_ARROW_TYPE_TO_DATACLOUD_TYPE = {
    na.Type.BOOL: "bool",
    # Hyper's narrowest signed integer type is smallint (16-bit); INT8/UINT8
    # have no real Hyper source and are mapped to the closest safe bucket.
    na.Type.INT8: "smallint",
    na.Type.INT16: "smallint",
    na.Type.INT32: "integer",
    na.Type.UINT8: "smallint",
    na.Type.UINT16: "integer",
    # oid is Hyper's only unsigned type and is physically Arrow UINT32 --
    # confirmed live; it is not a wider/unsigned bigint.
    na.Type.UINT32: "oid",
    na.Type.INT64: "bigint",
    na.Type.UINT64: "bigint",
    na.Type.FLOAT: "float4",
    na.Type.HALF_FLOAT: "float4",
    na.Type.DOUBLE: "float8",
    na.Type.DECIMAL128: "numeric",
    na.Type.DECIMAL256: "numeric",
    na.Type.STRING: "varchar",
    na.Type.LARGE_STRING: "varchar",
    na.Type.STRING_VIEW: "varchar",
    na.Type.DATE32: "date",
    na.Type.DATE64: "date",
    # Mirrors JDBC's ArrowToHyperTypeMapper.visit(ArrowType.Time), which maps
    # both bit widths to HyperType.time() unconditionally (Arrow's Time type,
    # unlike Timestamp, has no timezone attribute to branch on).
    na.Type.TIME32: "time",
    na.Type.TIME64: "time",
    na.Type.BINARY: "bytea",
    na.Type.LARGE_BINARY: "bytea",
    na.Type.FIXED_SIZE_BINARY: "bytea",
    na.Type.BINARY_VIEW: "bytea",
    # Confirmed live: INTERVAL '1 day 2 hours' arrives as
    # INTERVAL_MONTH_DAY_NANO, value (months, days, nanoseconds) e.g.
    # (0, 1, 7200000000000). Hyper has no fixed ratio between months and
    # days, so this is passed through as that tuple rather than converted to
    # a timedelta -- see convert_datacloud_value's "interval" branch.
    na.Type.INTERVAL_MONTHS: "interval",
    na.Type.INTERVAL_DAY_TIME: "interval",
    na.Type.INTERVAL_MONTH_DAY_NANO: "interval",
}


def _contains_decimal(field: "na.Schema") -> bool:
    """True if a decimal type appears anywhere inside the field's nested children."""
    return any(
        child.type in (na.Type.DECIMAL128, na.Type.DECIMAL256) or _contains_decimal(child) for child in field.fields
    )


def _arrow_type_to_datacloud_type(field: "na.Schema") -> Tuple[str, Optional[int], Optional[int]]:
    """
    Map a nanoarrow field's Arrow type to the lowercase Data Cloud type
    vocabulary already recognized by types.py (varchar/numeric/etc.), plus
    precision/scale for decimal columns.

    Args:
        field: Per-column Schema object (from an IPC stream's struct schema)

    Returns:
        (datacloud_type_name, precision, scale)

    Raises:
        NotSupportedError: If the field's Arrow type has no Data Cloud
            equivalent (e.g. STRUCT, MAP, DURATION, unions, dictionary-encoded
            columns, or a list with decimal elements).
    """
    arrow_type = field.type

    if arrow_type == na.Type.TIMESTAMP:
        # A tz-naive Arrow timestamp is a different SQL type than a tz-aware
        # one; collapsing both to "timestamptz" would silently discard that
        # distinction, so branch on the field's actual timezone like JDBC does.
        type_name = "timestamp" if field.timezone is None else "timestamptz"
        return type_name, None, None

    if arrow_type in (na.Type.DECIMAL128, na.Type.DECIMAL256):
        return "numeric", field.precision, field.scale

    if arrow_type in (na.Type.LIST, na.Type.LARGE_LIST):
        # nanoarrow hands back a nested list as a plain Python list, but it
        # decodes decimal elements as unsigned (see _decode_signed_decimal_column,
        # which only fixes top-level columns). Refuse them rather than return
        # wrong numbers.
        if _contains_decimal(field):
            raise NotSupportedError(
                f"Arrow type {arrow_type!r} for column {field.name!r} holds decimal "
                "elements, which the Data Cloud connector cannot decode reliably"
            )
        return "array", None, None

    type_name = _ARROW_TYPE_TO_DATACLOUD_TYPE.get(arrow_type)
    if type_name is None:
        raise NotSupportedError(
            f"Arrow type {arrow_type!r} for column {field.name!r} is not "
            "supported by the Data Cloud connector's Arrow output format"
        )

    return type_name, None, None


# Hyper tags the Arrow fields of types that have no Arrow type of their own
# with a "hyper:type" entry (checked against Hyper: char(n) is Char, char(1)
# is Char1, json is JSON, geography is Geography). A length-bounded varchar(n)
# or char(n) also carries "hyper:max_string_length".
_HYPER_TYPE_OIDS = {
    b"Char": BPCHAR_OID,
    b"Char1": CHAR1_OID,
    b"JSON": JSON_OID,
    b"Geography": GEOGRAPHY_OID,
}


def _arrow_type_oid(field: "na.Schema") -> int:
    """
    Return the type id Hyper reports for a column (what pg_typeof() gives),
    from the field's Arrow type and Hyper's field metadata.

    Raises:
        NotSupportedError: If the field, or a list's element, has an Arrow type
            with no Data Cloud equivalent (see _arrow_type_to_datacloud_type).
    """
    if field.type in (na.Type.LIST, na.Type.LARGE_LIST):
        # An array's id is the array type of its element. Hyper has no
        # multi-dimensional arrays, so a list of lists has no id.
        array_oid = array_type_oid(_arrow_type_oid(field.field(0)))
        if array_oid is None:
            raise NotSupportedError(f"Column {field.name!r} is a nested list, which Data Cloud does not produce")
        return array_oid

    metadata = dict(field.metadata.items())
    hyper_type_oid = _HYPER_TYPE_OIDS.get(metadata.get(b"hyper:type"))
    if hyper_type_oid is not None:
        return hyper_type_oid

    type_name, _, _ = _arrow_type_to_datacloud_type(field)
    if type_name == "varchar" and b"hyper:max_string_length" not in metadata:
        # No length: text, or an unbounded varchar, which Hyper reports as text.
        return TEXT_OID
    return DATACLOUD_TYPE_TO_OID[type_name]


def _decode_signed_decimal_column(column: "na.Array", scale: int, byte_width: int) -> List[Optional[Decimal]]:
    """
    Decode a decimal128/decimal256 column with the correct sign.

    nanoarrow 0.9.0 decodes the little-endian two's-complement value of a
    decimal as an unsigned integer, so -123.45 comes back as a huge positive
    number. The bytes in the Arrow buffer are correct, so read them directly
    as signed integers and let nanoarrow decide only which slots are NULL.
    A result with several record batches is a chunked array, so each chunk
    is decoded on its own.
    """
    values: List[Optional[Decimal]] = []
    for chunk in column.iter_chunks():
        data = bytes(chunk.buffer(1))
        for i, decoded in enumerate(chunk.to_pylist()):
            if decoded is None:
                values.append(None)
                continue
            start = (chunk.offset + i) * byte_width
            unscaled = int.from_bytes(data[start : start + byte_width], "little", signed=True)
            # The string constructor is exact; scaleb() would round to the 28-digit decimal context.
            values.append(Decimal(f"{unscaled}E{-scale}"))
    return values


@dataclass
class ColumnMetadata:
    """
    Metadata for a result column.

    Attributes:
        name: Column name
        type: Data Cloud type name (e.g., "Varchar", "Numeric", "TimestampTZ")
        nullable: Whether the column can contain NULL values
        precision: Numeric precision (for Numeric types)
        scale: Numeric scale (for Numeric types)
        type_oid: Type id that cursor.description reports as type_code; None
            means it is looked up from type
    """

    name: str
    type: str
    nullable: bool = True
    precision: Optional[int] = None
    scale: Optional[int] = None
    type_oid: Optional[int] = None

    @classmethod
    def from_arrow_field(cls, field: "na.Schema") -> "ColumnMetadata":
        """
        Create ColumnMetadata from a nanoarrow field schema.

        Args:
            field: Per-column Schema object from the IPC stream's struct schema

        Returns:
            ColumnMetadata instance
        """
        type_name, precision, scale = _arrow_type_to_datacloud_type(field)
        return cls(
            name=field.name,
            type=type_name,
            nullable=field.nullable,
            precision=precision,
            scale=scale,
            type_oid=_arrow_type_oid(field),
        )


@dataclass
class QueryResponse:
    """
    Complete response from a query execution or result fetch.

    Attributes:
        data: List of rows, where each row is a list of values
        metadata: List of column metadata
        returned_rows: Number of rows returned in this response
        status: Query status information (optional, not present in all responses)
    """

    data: List[List[Any]]
    metadata: List[ColumnMetadata]
    returned_rows: int
    status: Optional[QueryStatus] = None

    @classmethod
    def from_arrow_bytes(cls, raw: bytes, status: Optional[QueryStatus] = None) -> "QueryResponse":
        """
        Create QueryResponse by parsing an Arrow IPC stream.

        The v3 API returns Arrow IPC stream bytes directly as the response body
        when the request's Accept header negotiates
        application/vnd.apache.arrow.stream. This stream never carries status —
        the caller parses that separately from the x-hyperdb-status response
        header.

        Args:
            raw: Raw Arrow IPC stream bytes (response.content)
            status: Optional QueryStatus to attach (parsed by the caller from
                the x-hyperdb-status header)

        Returns:
            QueryResponse instance
        """
        with na.ArrayStream.from_readable(raw) as stream:
            schema = stream.schema
            array = stream.read_all()

        metadata = [ColumnMetadata.from_arrow_field(field) for field in schema.fields]
        try:
            rows = [list(row) for row in array.iter_tuples()]
        except (OverflowError, ValueError) as e:
            # e.g. a date or timestamp outside the range Python can represent
            raise DataError(f"Cannot decode a result value: {e}") from e
        for index, field in enumerate(schema.fields):
            if field.type in (na.Type.DECIMAL128, na.Type.DECIMAL256):
                byte_width = 16 if field.type == na.Type.DECIMAL128 else 32
                column = _decode_signed_decimal_column(array.child(index), field.scale, byte_width)
                for row, value in zip(rows, column):
                    row[index] = value

        return cls(
            data=rows,
            metadata=metadata,
            returned_rows=len(rows),
            status=status,
        )
