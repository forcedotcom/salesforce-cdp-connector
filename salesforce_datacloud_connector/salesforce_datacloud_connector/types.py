"""
Type system for Salesforce Data Cloud Driver.

This module handles type conversions between Data Cloud types and Python types,
and implements DB-API 2.0 type objects.
"""

from datetime import date, datetime, time
from decimal import Decimal
from typing import Any, Dict, Iterable, Optional

from dateutil import parser as dateutil_parser


# Type OIDs. cursor.description reports a column's type as the numeric id that
# Hyper's pg_typeof() returns for it, as psycopg does for PostgreSQL. Hyper uses
# PostgreSQL's ids for the types they share, so code written against psycopg
# sees the same numbers. Two ids are Hyper's own: char(1) is 18 (PostgreSQL
# reports char(1) as bpchar, 1042), and geography is 5003, which PostgreSQL
# does not have.
BOOL_OID = 16
BYTEA_OID = 17
CHAR1_OID = 18
INT8_OID = 20
INT2_OID = 21
INT4_OID = 23
TEXT_OID = 25
OID_OID = 26
JSON_OID = 114
FLOAT4_OID = 700
FLOAT8_OID = 701
BPCHAR_OID = 1042
VARCHAR_OID = 1043
DATE_OID = 1082
TIME_OID = 1083
TIMESTAMP_OID = 1114
TIMESTAMPTZ_OID = 1184
INTERVAL_OID = 1186
NUMERIC_OID = 1700
GEOGRAPHY_OID = 5003

# Element type id -> id of the array of that type, from Hyper's pg_type.typarray.
_ARRAY_OIDS = {
    BOOL_OID: 1000,
    BYTEA_OID: 1001,
    CHAR1_OID: 1002,
    INT8_OID: 1016,
    INT2_OID: 1005,
    INT4_OID: 1007,
    TEXT_OID: 1009,
    OID_OID: 1028,
    JSON_OID: 199,
    FLOAT4_OID: 1021,
    FLOAT8_OID: 1022,
    BPCHAR_OID: 1014,
    VARCHAR_OID: 1015,
    DATE_OID: 1182,
    TIME_OID: 1183,
    TIMESTAMP_OID: 1115,
    TIMESTAMPTZ_OID: 1185,
    INTERVAL_OID: 1187,
    NUMERIC_OID: 1231,
    GEOGRAPHY_OID: 5004,
}


def array_type_oid(element_oid: int) -> Optional[int]:
    """Return the type id of an array of element_oid, or None if Hyper has no such array type."""
    return _ARRAY_OIDS.get(element_oid)


# DB-API 2.0 Type Objects
class DBAPITypeObject:
    """
    A DB-API 2.0 type object: a named group of type ids.

    It compares equal to the type_code of every column whose type is in the
    group, so ``cursor.description[i][1] == NUMBER`` is true for every numeric
    column while each type keeps its own id.
    """

    def __init__(self, name: str, oids: Iterable[int]):
        self.name = name
        self.values = frozenset(oids)

    def __eq__(self, other):
        if isinstance(other, DBAPITypeObject):
            return self.values == other.values
        if isinstance(other, int):
            return other in self.values
        return NotImplemented

    def __hash__(self):
        return hash(self.values)

    def __repr__(self):
        return f"{self.__class__.__name__}({self.name!r}, {tuple(sorted(self.values))!r})"


# DB-API 2.0 mandated type objects. The groups follow psycopg's, so bool, json,
# geography and arrays are in none of them, oid is ROWID and interval is
# DATETIME. STRING also holds 18 because Hyper reports char(1) with that id.
STRING = DBAPITypeObject("STRING", (TEXT_OID, VARCHAR_OID, BPCHAR_OID, CHAR1_OID))
BINARY = DBAPITypeObject("BINARY", (BYTEA_OID,))
NUMBER = DBAPITypeObject("NUMBER", (INT2_OID, INT4_OID, INT8_OID, FLOAT4_OID, FLOAT8_OID, NUMERIC_OID))
DATETIME = DBAPITypeObject("DATETIME", (DATE_OID, TIME_OID, TIMESTAMP_OID, TIMESTAMPTZ_OID, INTERVAL_OID))
ROWID = DBAPITypeObject("ROWID", (OID_OID,))


# Data Cloud type name -> type id, for column metadata that carries only a
# name. Results read from Arrow carry the id itself (ColumnMetadata.type_oid),
# which also tells text, varchar, char, json and geography apart. The
# lowercase names are the ones api/models.py assigns to Arrow columns; the
# capitalized ones are the PG metadata catalog's (_metadata_pg.py), where
# Integer also covers smallint and TimestampTZ also covers timestamp.
DATACLOUD_TYPE_TO_OID: Dict[str, int] = {
    "bool": BOOL_OID,
    "smallint": INT2_OID,
    "integer": INT4_OID,
    "bigint": INT8_OID,
    "oid": OID_OID,
    "float4": FLOAT4_OID,
    "float8": FLOAT8_OID,
    "numeric": NUMERIC_OID,
    "varchar": VARCHAR_OID,
    "char": BPCHAR_OID,
    "text": TEXT_OID,
    "json": JSON_OID,
    "bytea": BYTEA_OID,
    "date": DATE_OID,
    "time": TIME_OID,
    "timestamp": TIMESTAMP_OID,
    "timestamptz": TIMESTAMPTZ_OID,
    "interval": INTERVAL_OID,
    "Boolean": BOOL_OID,
    "Integer": INT4_OID,
    "BigInt": INT8_OID,
    "Float": FLOAT4_OID,
    "Double": FLOAT8_OID,
    "Numeric": NUMERIC_OID,
    "Varchar": VARCHAR_OID,
    "Text": TEXT_OID,
    "Date": DATE_OID,
    "Time": TIME_OID,
    "Timestamp": TIMESTAMP_OID,
    "TimestampTZ": TIMESTAMPTZ_OID,
}

# Case-insensitive index of the map above: both spellings resolve to the same id.
_DATACLOUD_TYPE_TO_OID_LOWER = {key.lower(): value for key, value in DATACLOUD_TYPE_TO_OID.items()}


def convert_datacloud_value(
    value: Any, datacloud_type: str, precision: Optional[int] = None, scale: Optional[int] = None
) -> Any:
    """
    Convert a value from Data Cloud type to Python type.

    Args:
        value: The value from Data Cloud API response
        datacloud_type: The Data Cloud type name (e.g., "Varchar", "Numeric", "TimestampTZ")
        precision: Optional precision for Numeric types
        scale: Optional scale for Numeric types

    Returns:
        The value converted to the appropriate Python type

    Raises:
        ValueError: If the value cannot be converted to the target type
    """
    # Handle NULL values
    if value is None:
        return None

    # v3 returns lowercase type names; the PG catalog emits capitalized ones.
    # Normalize so both resolve. `or ""` guards against a missing/None type.
    normalized_type = (datacloud_type or "").lower()

    try:
        # Varchar/char → str. Every Arrow string column (text, varchar, char,
        # json) is named "varchar" here; their own ids are carried separately
        # in ColumnMetadata.type_oid, so they all share this conversion.
        if normalized_type in ("varchar", "char"):
            return str(value)

        # Numeric → Decimal/int/float
        elif normalized_type == "numeric":
            # A scale-0 numeric stays a Decimal, like every other numeric
            # column, so a column never changes Python type with its scale
            # and values such as numeric(18,0) keep their exact representation.
            if scale == 0:
                return value if isinstance(value, Decimal) else Decimal(str(value))
            # Arrow's decimal128/decimal256 columns already decode to an
            # exact Decimal (see QueryResponse.from_arrow_bytes). Re-coercing
            # it through float() would throw away precision for no reason, so
            # pass it through unchanged; the float/Decimal coercion below is
            # only for values that arrive as plain str/number.
            elif isinstance(value, Decimal):
                return value
            # If precision/scale not specified or low precision, use float
            elif precision is None or precision <= 15:
                return float(value)
            # For high precision, use Decimal
            else:
                return Decimal(str(value))

        # Integer types → int. oid is Hyper's unsigned 32-bit id type; it has
        # no distinct Python representation, so it collapses into plain int.
        elif normalized_type in ("integer", "bigint", "smallint", "oid"):
            return int(value)

        # Float types → float. float4/float8 are the real v3 spec names for
        # REAL/DOUBLE PRECISION; "float"/"double" are kept for the PG
        # metadata catalog's capitalized "Float"/"Double".
        elif normalized_type in ("float", "double", "float4", "float8"):
            return float(value)

        # bytea → bytes, unchanged. nanoarrow already decodes it to native
        # Python bytes -- no base64 decoding is needed here.
        elif normalized_type == "bytea":
            return value

        # json arrives as an Arrow string column, named "varchar" like any
        # other (its type_code is still 114), and is returned as the raw JSON
        # text, unparsed.

        # interval → passed through unconverted. Arrow delivers a raw
        # (months, days, nanoseconds) tuple (confirmed live), which does not
        # map losslessly onto a Python stdlib type (timedelta cannot exactly
        # represent month-based durations), so this is a deliberate,
        # documented pass-through rather than a conversion.
        elif normalized_type == "interval":
            return value

        # Timestamp / TimestampTZ → datetime (naive or tz-aware, respectively)
        elif normalized_type in ("timestamp", "timestamptz"):
            if isinstance(value, datetime):
                return value
            # Parse string timestamp
            return dateutil_parser.parse(value)

        # Date → date
        elif normalized_type == "date":
            if isinstance(value, date):
                return value
            # Parse string date
            dt = dateutil_parser.parse(value)
            return dt.date()

        # Time → time
        elif normalized_type == "time":
            if isinstance(value, time):
                return value
            # Parse string time
            dt = dateutil_parser.parse(value)
            return dt.time()

        # Boolean → bool
        elif normalized_type in ("boolean", "bool"):
            if isinstance(value, bool):
                return value
            # Handle string representations
            if isinstance(value, str):
                return value.lower() in ("true", "1", "yes", "t")
            return bool(value)

        # Text → str
        elif normalized_type == "text":
            return str(value)

        # Unknown type - return as-is
        else:
            return value

    except (ValueError, TypeError, ArithmeticError) as e:
        raise ValueError(f"Cannot convert value {value!r} to type {datacloud_type}: {e}") from e


def infer_sql_parameter_type(value: Any) -> str:
    """
    Infer the Data Cloud SQL parameter type from a Python value.

    This is used when converting named parameters to the sqlParameters array format.

    Args:
        value: Python value

    Returns:
        Data Cloud type name (e.g., "Varchar", "Numeric", "Boolean")
    """
    if value is None:
        return "Varchar"  # Default for NULL
    elif isinstance(value, bool):
        return "Boolean"
    elif isinstance(value, int):
        return "Numeric"
    elif isinstance(value, float):
        return "Numeric"
    elif isinstance(value, Decimal):
        return "Numeric"
    elif isinstance(value, datetime):
        return "TimestampTZ"
    elif isinstance(value, date):
        return "Date"
    elif isinstance(value, time):
        return "Time"
    elif isinstance(value, str):
        return "Varchar"
    else:
        # Unknown types are not bound by this helper; see api/param_encoding.py (unsupported types raise ProgrammingError)
        return "Varchar"


def build_description_tuple(column_metadata: dict) -> tuple:
    """
    Build a DB-API 2.0 cursor.description tuple from column metadata.

    The description tuple format is:
    (name, type_code, display_size, internal_size, precision, scale, null_ok)

    type_code is the column's type id (an int), which compares equal to its
    DB-API type object (STRING, NUMBER, ...). It comes from "type_oid" when
    the metadata has one, otherwise from the type name; a name with no known
    id reports text (25), which is in STRING.

    Args:
        column_metadata: Column metadata from Data Cloud API response

    Returns:
        A 7-element tuple conforming to DB-API 2.0 specification
    """
    name = column_metadata.get("name")
    datacloud_type = column_metadata.get("type", "Varchar")
    nullable = column_metadata.get("nullable", True)
    precision = column_metadata.get("precision")
    scale = column_metadata.get("scale")

    type_code = column_metadata.get("type_oid")
    if type_code is None:
        # Case-insensitive: v3 lowercase + PG-catalog capitalized names.
        type_code = _DATACLOUD_TYPE_TO_OID_LOWER.get((datacloud_type or "").lower(), TEXT_OID)

    # display_size and internal_size are often None in DB-API implementations
    display_size = None
    internal_size = None

    return (
        name,  # name
        type_code,  # type_code
        display_size,  # display_size
        internal_size,  # internal_size
        precision,  # precision
        scale,  # scale
        nullable,  # null_ok
    )
