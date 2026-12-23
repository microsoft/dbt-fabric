import datetime as dt
import struct
from types import SimpleNamespace
from unittest import mock

import pytest

from dbt.adapters.contracts.connection import ConnectionState
from dbt.adapters.fabric.fabric_connection_manager import (
    FabricConnectionManager,
    bool_to_connection_string_arg,
    byte_array_to_datetime,
)
from dbt.adapters.fabric.fabric_credentials import FabricCredentials
from dbt.adapters.sql.connections import SQLConnectionManager


class TestBoolToConnectionStringArg:
    def test_true_value(self):
        assert bool_to_connection_string_arg("Encrypt", True) == "Encrypt=Yes"

    def test_false_value(self):
        assert bool_to_connection_string_arg("Encrypt", False) == "Encrypt=No"

    def test_different_key(self):
        assert (
            bool_to_connection_string_arg("TrustServerCertificate", True)
            == "TrustServerCertificate=Yes"
        )


class TestByteArrayToDatetime:
    def _pack(self, year, month, day, hour, minute, second, nanoseconds, tz_hour, tz_minute):
        return struct.pack(
            "<6hI2h", year, month, day, hour, minute, second, nanoseconds, tz_hour, tz_minute
        )

    def test_utc_datetime(self):
        data = self._pack(2024, 3, 15, 10, 30, 45, 123456000, 0, 0)
        result = byte_array_to_datetime(data)
        assert result == dt.datetime(2024, 3, 15, 10, 30, 45, 123456, tzinfo=dt.UTC)

    def test_positive_offset(self):
        data = self._pack(2025, 12, 31, 23, 59, 59, 0, 5, 30)
        result = byte_array_to_datetime(data)
        assert result.year == 2025
        assert result.month == 12
        assert result.day == 31
        assert result.hour == 23
        assert result.minute == 59
        assert result.second == 59
        assert result.microsecond == 0
        assert result.tzinfo == dt.timezone(dt.timedelta(hours=5, minutes=30))

    def test_negative_offset(self):
        data = self._pack(2023, 1, 1, 0, 0, 0, 500000000, -8, 0)
        result = byte_array_to_datetime(data)
        assert result.microsecond == 500000
        assert result.tzinfo == dt.timezone(dt.timedelta(hours=-8))

    def test_nanoseconds_truncated_to_microseconds(self):
        data = self._pack(2024, 6, 15, 12, 0, 0, 999999999, 0, 0)
        result = byte_array_to_datetime(data)
        assert result.microsecond == 999999


class TestDataTypeCodeToName:
    @pytest.mark.parametrize(
        ("type_code", "expected"),
        [
            ("<class 'str'>", "varchar"),
            ("<class 'int'>", "int"),
            ("<class 'float'>", "bigint"),
            ("<class 'bool'>", "bit"),
            ("<class 'datetime.datetime'>", "datetime2(6)"),
            ("<class 'datetime.date'>", "date"),
            ("<class 'decimal.Decimal'>", "decimal"),
        ],
    )
    def test_known_types(self, type_code, expected):
        assert FabricConnectionManager.data_type_code_to_name(type_code) == expected

    def test_unknown_type_raises(self):
        with pytest.raises(KeyError):
            FabricConnectionManager.data_type_code_to_name("<class 'unknown'>")


class TestServicePrincipalConnectionString:
    def test_uses_mssql_python_supported_keywords(self):
        credentials = FabricCredentials(
            database="warehouse",
            schema="dbo",
            host="server.datawarehouse.fabric.microsoft.com",
            authentication="ActiveDirectoryServicePrincipal",
            tenant_id="tenant-id",
            client_id="client-id",
            client_secret="client-secret",
            lock_timeout=0,
        )
        connection = SimpleNamespace(
            state=ConnectionState.INIT,
            credentials=credentials,
            handle=None,
        )
        handle = mock.MagicMock()
        token_provider = mock.MagicMock()
        token_provider.get_sql_attrs_before.return_value = None

        def retry_connection(connection, connect, **kwargs):
            connection.handle = connect()
            connection.state = ConnectionState.OPEN
            return connection

        with (
            mock.patch("mssql_python.connect", return_value=handle) as connect,
            mock.patch.object(
                FabricConnectionManager,
                "get_fabric_token_provider",
                return_value=token_provider,
            ),
            mock.patch.object(
                FabricConnectionManager,
                "retry_connection",
                side_effect=retry_connection,
            ),
        ):
            FabricConnectionManager.open(connection)

        connection_string = connect.call_args.args[0]
        assert "Authentication=ActiveDirectoryServicePrincipal" in connection_string
        assert "UID={client-id}" in connection_string
        assert "PWD={client-secret}" in connection_string
        assert "Authority Id" not in connection_string
        assert "tenant-id" not in connection_string


class TestServicePrincipalAliasConnectionFlow:
    """Regression test for https://github.com/microsoft/dbt-fabric/issues/434:
    the legacy ``authentication: ServicePrincipal`` alias must still be able
    to open a connection end-to-end, using the real ``FabricTokenProvider``
    (only the underlying azure-identity credential is mocked).
    """

    def test_serviceprincipal_alias_opens_connection_via_access_token(self):
        credentials = FabricCredentials(
            database="warehouse",
            schema="dbo",
            host="server.datawarehouse.fabric.microsoft.com",
            authentication="ServicePrincipal",
            tenant_id="tenant-id",
            client_id="client-id",
            client_secret="client-secret",
            lock_timeout=0,
        )
        connection = SimpleNamespace(
            state=ConnectionState.INIT,
            credentials=credentials,
            handle=None,
        )
        handle = mock.MagicMock()

        def retry_connection(connection, connect, **kwargs):
            connection.handle = connect()
            connection.state = ConnectionState.OPEN
            return connection

        from azure.core.credentials import AccessToken
        from azure.identity import ClientSecretCredential

        with (
            mock.patch("mssql_python.connect", return_value=handle) as connect,
            mock.patch.object(
                ClientSecretCredential,
                "get_token",
                return_value=AccessToken(token="alias-token", expires_on=9999999999),
            ),
            mock.patch.object(
                FabricConnectionManager,
                "retry_connection",
                side_effect=retry_connection,
            ),
        ):
            FabricConnectionManager.open(connection)

        # The connection succeeded (no "Unsupported authentication method"
        # error) and the token was attached via attrs_before rather than the
        # connection string.
        connect.assert_called_once()
        assert connection.state == ConnectionState.OPEN
        attrs_before = connect.call_args.kwargs.get("attrs_before")
        assert attrs_before is not None


class MockCursor:
    def __init__(self, messages=None, rowcount=-1):
        self.messages = messages
        self.rowcount = rowcount


class TestGetResponse:
    def test_no_messages_returns_ok(self):
        cursor = MockCursor(messages=None)
        response = FabricConnectionManager.get_response(cursor)
        assert response._message == "OK"
        assert response.query_id is None

    def test_empty_messages_returns_ok(self):
        cursor = MockCursor(messages=[])
        response = FabricConnectionManager.get_response(cursor)
        assert response._message == "OK"

    def test_extracts_statement_id(self):
        cursor = MockCursor(messages=[("info", "Statement id: {abc-123-def}")])
        response = FabricConnectionManager.get_response(cursor)
        assert response.query_id == "abc-123-def"
        assert response._message == "OK"

    def test_filters_changed_database_context(self):
        cursor = MockCursor(messages=[("info", "Changed database context to 'mydb'.")])
        response = FabricConnectionManager.get_response(cursor)
        assert response._message == "OK"

    def test_keeps_other_messages(self):
        cursor = MockCursor(messages=[("info", "Warning: something happened")])
        response = FabricConnectionManager.get_response(cursor)
        assert response._message == "Warning: something happened"

    def test_multiple_messages_joined(self):
        cursor = MockCursor(
            messages=[
                ("info", "First message"),
                ("info", "Changed database context to 'x'."),
                ("info", "Second message"),
            ]
        )
        response = FabricConnectionManager.get_response(cursor)
        assert response._message == "First message\nSecond message"

    def test_rows_affected(self):
        cursor = MockCursor(messages=[], rowcount=42)
        response = FabricConnectionManager.get_response(cursor)
        assert response.rows_affected == 42

    def test_statement_id_with_other_messages(self):
        cursor = MockCursor(
            messages=[
                ("info", "statement id: {uuid-value-here}"),
                ("info", "Some useful info"),
            ]
        )
        response = FabricConnectionManager.get_response(cursor)
        assert response.query_id == "uuid-value-here"
        assert response._message == "Some useful info"


def test_transaction_control_sends_no_sql():
    """Fabric connections autocommit every statement; dbt's begin/commit/rollback
    calls from materializations must not open or end Warehouse transactions."""
    manager = FabricConnectionManager.__new__(FabricConnectionManager)
    connection = mock.Mock()

    with mock.patch.object(SQLConnectionManager, "add_query") as add_query:
        manager.begin()
        manager.commit()
        manager.commit_if_has_connection()
        FabricConnectionManager._rollback(connection)

    add_query.assert_not_called()
    connection.handle.cursor.assert_not_called()
