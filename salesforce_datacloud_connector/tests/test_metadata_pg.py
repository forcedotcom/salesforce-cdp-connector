"""
Unit tests for pg_catalog metadata queries.

These tests verify the pg_catalog query approach without requiring a real connection.
"""

import pytest
from unittest.mock import Mock
from salesforce_datacloud_connector._metadata_pg import (
    list_tables_pg,
    get_table_metadata_pg,
    _build_tables_query,
    _build_columns_query,
    _map_pg_type_to_datacloud,
    _create_field_from_row,
)
from salesforce_datacloud_connector.exceptions import ProgrammingError
from salesforce_datacloud_connector.metadata import DataCloudTable


class TestBuildQueries:
    """Test SQL query building functions."""

    def test_build_tables_query_no_filters(self):
        """Test building tables query without filters."""
        sql, params = _build_tables_query(None, None, None)
        assert "FROM pg_catalog.pg_namespace n" in sql
        assert "JOIN pg_catalog.pg_class c" in sql
        assert "ORDER BY n.nspname, c.relname" in sql
        assert params == {}

    def test_build_tables_query_with_schema_filter(self):
        """Test building tables query with schema pattern."""
        sql, params = _build_tables_query("public", None, None)
        # v3 speaks positional (qmark) parameters only, so the placeholder must
        # be ? rather than a :named placeholder.
        assert "n.nspname LIKE ?" in sql
        assert params["schema_pattern"] == "public"

    def test_build_tables_query_with_table_filter(self):
        """Test building tables query with table name pattern."""
        sql, params = _build_tables_query(None, "Account%", None)
        assert "c.relname LIKE ?" in sql
        assert params["table_name_pattern"] == "Account%"

    def test_build_tables_query_uses_positional_placeholders(self):
        """Regression: the v3 client sends positional (qmark) parameters, so
        the generated SQL must never contain :named placeholders. A named
        placeholder here made the live server reject every catalog query with
        "conflicting parameter style 'named' ... set to 'qmark'"."""
        sql, params = _build_tables_query("public", "Account%", None)
        assert ":schema_pattern" not in sql
        assert ":table_name_pattern" not in sql
        # One qmark per filter, in insertion order (schema then table) so the
        # positional array _bind_parameters builds lines up with the SQL.
        assert sql.count("?") == 2
        assert list(params.keys()) == ["schema_pattern", "table_name_pattern"]

    def test_build_tables_query_with_type_filter(self):
        """Test building tables query with table types."""
        sql, params = _build_tables_query(None, None, ["TABLE", "VIEW"])
        assert "c.relkind IN ('r', 'v')" in sql

    def test_build_tables_query_type_filter_accepts_names_and_relkinds(self):
        """Type names are case-insensitive and raw pg relkind letters are accepted."""
        sql, _ = _build_tables_query(None, None, ["table", "m", "Partitioned Table"])
        assert "c.relkind IN ('r', 'm', 'p')" in sql

    @pytest.mark.parametrize(
        "bad_type",
        [
            "x') OR 1=1 --",
            "TABLE'); DROP TABLE t; --",
            "' UNION SELECT 1 --",
            "rv",
            "",
            "SYNONYM",
        ],
    )
    def test_build_tables_query_type_filter_rejects_unknown_values(self, bad_type):
        """Values that are not a known table type or relkind must never reach the SQL."""
        with pytest.raises(ProgrammingError):
            _build_tables_query(None, None, ["TABLE", bad_type])

    def test_build_queries_exact_match_uses_equality(self):
        """exact=True compares names with = so % and _ are not wildcards."""
        for sql, params in (
            _build_tables_query("public", "Account", None, exact=True),
            _build_columns_query("public", "Account", exact=True),
        ):
            assert "n.nspname = ?" in sql
            assert "c.relname = ?" in sql
            assert "n.nspname LIKE ?" not in sql
            assert "c.relname LIKE ?" not in sql
            assert params == {"schema_pattern": "public", "table_name_pattern": "Account"}

    def test_build_columns_query_no_filters(self):
        """Test building columns query without filters."""
        sql, params = _build_columns_query(None, None)
        assert "FROM pg_catalog.pg_namespace n" in sql
        assert "JOIN pg_catalog.pg_attribute a" in sql
        assert "ORDER BY n.nspname, c.relname, a.attnum" in sql
        assert params == {}

    def test_build_columns_query_with_filters(self):
        """Test building columns query with filters."""
        sql, params = _build_columns_query("public", "Account%")
        # v3 positional (qmark) parameters, not :named placeholders.
        assert "n.nspname LIKE ?" in sql
        assert "c.relname LIKE ?" in sql
        assert ":schema_pattern" not in sql
        assert ":table_name_pattern" not in sql
        assert sql.count("?") == 2
        assert params["schema_pattern"] == "public"
        assert params["table_name_pattern"] == "Account%"
        # Insertion order must be schema then table to match the positional array.
        assert list(params.keys()) == ["schema_pattern", "table_name_pattern"]


class TestTypeMapping:
    """Test PostgreSQL type to Data Cloud type mapping."""

    def test_map_simple_integer_type(self):
        """Test mapping simple integer type."""
        dc_type, precision, scale = _map_pg_type_to_datacloud("integer")
        assert dc_type == "Integer"
        assert precision is None
        assert scale is None

    def test_map_varchar_with_length(self):
        """Test mapping varchar with length."""
        dc_type, precision, scale = _map_pg_type_to_datacloud("character varying(255)")
        assert dc_type == "Varchar"
        assert precision == 255
        assert scale is None

    def test_map_numeric_with_precision_and_scale(self):
        """Test mapping numeric with precision and scale."""
        dc_type, precision, scale = _map_pg_type_to_datacloud("numeric(18,2)")
        assert dc_type == "Numeric"
        assert precision == 18
        assert scale == 2

    def test_map_timestamp_with_timezone(self):
        """Test mapping timestamp with time zone."""
        dc_type, precision, scale = _map_pg_type_to_datacloud("timestamp with time zone")
        assert dc_type == "TimestampTZ"
        assert precision is None
        assert scale is None

    def test_map_boolean_type(self):
        """Test mapping boolean type."""
        dc_type, precision, scale = _map_pg_type_to_datacloud("boolean")
        assert dc_type == "Boolean"
        assert precision is None
        assert scale is None

    def test_map_unknown_type_defaults_to_varchar(self):
        """Test that unknown types default to Varchar."""
        dc_type, precision, scale = _map_pg_type_to_datacloud("unknown_type")
        assert dc_type == "Varchar"


class TestCreateFieldFromRow:
    """Test creating Field objects from query rows."""

    def test_create_field_from_tuple_row(self):
        """Test creating Field from tuple row."""
        # Mock cursor description
        cursor = Mock()
        cursor.description = [
            ("schema_name", None),
            ("table_name", None),
            ("column_name", None),
            ("ordinal_position", None),
            ("data_type", None),
            ("is_nullable", None),
        ]

        # Row: schema, table, column_name, ordinal, data_type, is_nullable, default, description
        row = ("public", "Account", "Id", 1, "character varying(18)", True, None, None)

        field = _create_field_from_row(row, cursor)

        assert field.name == "Id"
        assert field.display_name == "Id"
        assert field.type == "Varchar"
        assert field.nullable is True
        assert field.precision == 18
        assert field.scale is None

    def test_create_field_numeric_type(self):
        """Test creating Field with numeric type."""
        cursor = Mock()
        cursor.description = [
            ("schema_name", None),
            ("table_name", None),
            ("column_name", None),
            ("ordinal_position", None),
            ("data_type", None),
            ("is_nullable", None),
        ]

        row = ("public", "Account", "Amount", 5, "numeric(18,2)", False, None, None)

        field = _create_field_from_row(row, cursor)

        assert field.name == "Amount"
        assert field.type == "Numeric"
        assert field.nullable is False
        assert field.precision == 18
        assert field.scale == 2


class TestListTablesPg:
    """Test list_tables_pg function."""

    def test_list_tables_pg_empty_result(self):
        """Test list_tables_pg with no tables."""
        cursor = Mock()
        cursor.fetchall.return_value = []

        result = list_tables_pg(cursor, dataspace="default")

        assert result == []
        assert cursor.execute.called

    def test_list_tables_pg_with_tables(self):
        """Test list_tables_pg with tables."""
        cursor = Mock()
        cursor.description = [
            ("schema_name", None),
            ("table_name", None),
            ("table_type", None),
            ("remarks", None),
        ]

        # Mock table rows
        table_rows = [
            ("public", "Account", "TABLE", "Account table"),
            ("public", "Contact", "TABLE", "Contact table"),
        ]

        # Mock column rows
        column_rows = [
            ("public", "Account", "Id", 1, "character varying(18)", False, None, None),
            ("public", "Account", "Name", 2, "character varying(255)", True, None, None),
            ("public", "Contact", "Id", 1, "character varying(18)", False, None, None),
        ]

        cursor.fetchall.side_effect = [table_rows, column_rows]

        result = list_tables_pg(cursor, dataspace="test_dataspace")

        assert len(result) == 2
        assert all(isinstance(table, DataCloudTable) for table in result)
        assert result[0].name == "Account"
        assert result[0].category == "public"
        assert result[0].dataspace == "test_dataspace"
        assert len(result[0].fields) == 2

        assert result[1].name == "Contact"
        assert len(result[1].fields) == 1


class TestGetTableMetadataPg:
    """Test get_table_metadata_pg function."""

    def test_get_table_metadata_pg_not_found(self):
        """Test get_table_metadata_pg with table not found."""
        cursor = Mock()
        cursor.fetchall.return_value = []

        result = get_table_metadata_pg(cursor, table_name="NonExistent", dataspace="default")

        assert result is None

    def test_get_table_metadata_pg_found(self):
        """Test get_table_metadata_pg with table found."""
        cursor = Mock()
        cursor.description = [
            ("schema_name", None),
            ("table_name", None),
            ("table_type", None),
            ("remarks", None),
        ]

        table_rows = [("public", "Account", "TABLE", None)]
        column_rows = [
            ("public", "Account", "Id", 1, "character varying(18)", False, None, None),
        ]

        cursor.fetchall.side_effect = [table_rows, column_rows]

        result = get_table_metadata_pg(cursor, table_name="Account", schema="public", dataspace="default")

        assert result is not None
        assert isinstance(result, DataCloudTable)
        assert result.name == "Account"
        assert len(result.fields) == 1

    @staticmethod
    def _two_schema_cursor():
        """Cursor whose catalog has the same table name in two schemas."""
        cursor = Mock()
        cursor.description = [
            ("schema_name", None),
            ("table_name", None),
            ("table_type", None),
            ("remarks", None),
        ]
        table_rows = [("public", "shared", "TABLE", None), ("other", "shared", "TABLE", None)]
        column_rows = [
            ("public", "shared", "Id", 1, "character varying(18)", False, None, None),
            ("other", "shared", "Id", 1, "character varying(18)", False, None, None),
        ]
        cursor.fetchall.side_effect = [table_rows, column_rows]
        return cursor

    def test_get_table_metadata_pg_ambiguous_name_raises_programming_error(self):
        """The same table in two schemas, with no schema given, is a ProgrammingError naming both."""
        cursor = self._two_schema_cursor()

        with pytest.raises(ProgrammingError) as exc_info:
            get_table_metadata_pg(cursor, table_name="shared", dataspace="default")

        message = str(exc_info.value)
        assert "Multiple tables named 'shared'" in message
        assert "public.shared" in message
        assert "other.shared" in message
        assert "specify a schema" in message

    def test_get_table_metadata_pg_ambiguous_name_is_not_interface_error(self):
        """Regression: this used to be raised as InterfaceError."""
        from salesforce_datacloud_connector.exceptions import InterfaceError

        cursor = self._two_schema_cursor()

        with pytest.raises(Exception) as exc_info:
            get_table_metadata_pg(cursor, table_name="shared", dataspace="default")

        assert not isinstance(exc_info.value, InterfaceError)

    @pytest.mark.parametrize("name", ["Account%", "Acc_unt", "%"])
    def test_get_table_metadata_pg_does_not_treat_wildcards_as_patterns(self, name):
        """A name containing % or _ must be matched literally, not as a LIKE pattern."""
        cursor = Mock()
        cursor.fetchall.return_value = []

        assert get_table_metadata_pg(cursor, table_name=name, schema="public%", dataspace="default") is None

        sql, params = cursor.execute.call_args_list[0].args
        assert "c.relname = ?" in sql
        assert "n.nspname = ?" in sql
        assert "c.relname LIKE ?" not in sql
        assert "n.nspname LIKE ?" not in sql
        assert params == {"schema_pattern": "public%", "table_name_pattern": name}

    def test_list_tables_pg_still_treats_patterns_as_like(self):
        """list_tables keeps LIKE semantics for its *_pattern arguments."""
        cursor = Mock()
        cursor.fetchall.return_value = []

        list_tables_pg(cursor, schema_pattern="sales%", table_name_pattern="Account%")

        sql, _ = cursor.execute.call_args_list[0].args
        assert "c.relname LIKE ?" in sql
        assert "n.nspname LIKE ?" in sql

    def test_get_table_metadata_pg_requires_table_name(self):
        """Test that get_table_metadata_pg requires table_name."""
        cursor = Mock()

        with pytest.raises(ValueError, match="table_name is required"):
            get_table_metadata_pg(cursor, table_name=None, dataspace="default")
