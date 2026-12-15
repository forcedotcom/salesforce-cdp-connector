"""Tests for the direct local client and the QueryClient seam."""

import json
import warnings
from unittest.mock import patch

import pyarrow as pa
import pytest
import requests
import responses

import salesforce_datacloud_connector as sfdc
from salesforce_datacloud_connector.api.client import DataCloudQueryClient
from salesforce_datacloud_connector.api.protocol import QueryClient
from salesforce_datacloud_connector.api.local_client import LocalClient
from salesforce_datacloud_connector.connection import Connection
from salesforce_datacloud_connector.http_options import HttpOptions

from ._arrow_fixtures import build_arrow_ipc_bytes

ENDPOINT = "http://localhost:8080"
HEADERS = {"ctx-tenant-id": "a360/env/abc", "ctx-user-id": "u1"}
STATUS = {"queryId": "q1", "completionStatus": "RESULTS_PRODUCED", "progress": 1.0, "rowCount": 2, "chunkCount": 1}


def _add_query_response():
    responses.add(
        responses.POST,
        f"{ENDPOINT}/v3/query",
        body=build_arrow_ipc_bytes([pa.field("id", pa.int32(), nullable=False)], [(1,), (2,)]),
        headers={"x-hyperdb-status": json.dumps(STATUS)},
        status=200,
    )


@responses.activate
def test_connect_none_runs_a_query_with_context_headers_and_databases():
    _add_query_response()
    dbs = [{"path": "/tmp/x.hyper", "alias": "x"}]
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, headers=HEADERS, dataspace="ds1", databases=dbs)
    cur = conn.cursor()
    cur.execute("select id from x.public.t")

    assert cur.fetchall() == [(1,), (2,)]
    request = responses.calls[0].request
    assert request.url == f"{ENDPOINT}/v3/query"
    assert request.headers["ctx-tenant-id"] == "a360/env/abc"
    assert request.headers["ctx-user-id"] == "u1"
    assert "dataspace" not in request.headers
    assert request.headers["ctx-dataspace-ds_name"] == "ds1"
    assert json.loads(request.body)["databases"] == dbs
    conn.close()


@responses.activate
def test_databases_are_omitted_when_not_given_and_defaults_apply():
    _add_query_response()
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT + "/")
    conn.cursor().execute("select 1")

    request = responses.calls[0].request
    assert "databases" not in json.loads(request.body)
    assert "ctx-user-id" not in request.headers and "ctx-tenant-id" not in request.headers
    assert request.headers["ctx-dataspace-ds_name"] == "default"


def test_databases_list_is_copied():
    dbs = [{"path": "/tmp/x.hyper", "alias": "x"}]
    client = LocalClient(ENDPOINT, dbs)
    dbs[0]["alias"] = "changed"
    assert client._extra_body() == {"databases": [{"path": "/tmp/x.hyper", "alias": "x"}]}


def test_endpoint_needs_a_scheme():
    with pytest.raises(ValueError, match="explicit scheme"):
        LocalClient("localhost:8080")


def test_both_clients_satisfy_the_protocol():
    assert isinstance(LocalClient(ENDPOINT), QueryClient)
    assert isinstance(DataCloudQueryClient("https://t.example.com", lambda: "tok"), QueryClient)


def test_cloud_client_is_unchanged():
    client = DataCloudQueryClient("https://t.example.com", lambda: "tok", dataspace="ds1")
    headers = client._get_headers()
    assert client._base_url == "https://t.example.com/api/v3/query"
    assert headers["ctx-dataspace-ds_name"] == "ds1"
    assert not {"dataspace", "ctx-tenant-id", "ctx-user-id"} & headers.keys()
    assert client._extra_body() == {}


def test_connection_uses_the_given_client():
    client = LocalClient(ENDPOINT)
    conn = Connection(client=client)
    assert conn._client is client
    conn.close()
    assert conn.closed


def test_connection_closes_its_own_session_but_not_the_callers():
    own = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT)
    own_session = own._client._http.session
    with patch.object(own_session, "close") as own_close:
        own.close()
    own_close.assert_called_once()

    mine = requests.Session()
    conn = Connection(client=LocalClient(ENDPOINT, None, http=HttpOptions(session=mine)))
    with patch.object(mine, "close") as mine_close:
        conn.close()
    mine_close.assert_not_called()


def test_connection_needs_a_provider_or_a_client():
    with pytest.raises(ValueError, match="token_provider or a client"):
        Connection()


def test_connection_closes_a_client_without_an_http_attribute():
    class Bare:
        pass

    Connection(client=Bare()).close()


@responses.activate
def test_headers_mapping_is_sent_with_every_request():
    for _ in range(2):
        _add_query_response()
    conn = sfdc.connect(
        auth_type="none",
        tenant_endpoint=ENDPOINT,
        headers={**HEADERS, "ctx-user-system-context": "true", "x-b3-traceid": "abc"},
    )
    conn.cursor().execute("select 1")
    conn.cursor().execute("select 1")
    for call in responses.calls:
        sent = call.request.headers
        assert sent["ctx-tenant-id"] == "a360/env/abc"
        assert sent["ctx-user-id"] == "u1"
        assert sent["ctx-user-system-context"] == "true"
        assert sent["x-b3-traceid"] == "abc"


@responses.activate
def test_headers_callable_is_invoked_per_request_and_follows_request_context():
    import contextvars

    trace = contextvars.ContextVar("trace", default="t0")
    for _ in range(2):
        _add_query_response()
    conn = sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, headers=lambda: {"x-b3-traceid": trace.get()})
    conn.cursor().execute("select 1")
    trace.set("t1")
    conn.cursor().execute("select 1")
    assert [c.request.headers["x-b3-traceid"] for c in responses.calls] == ["t0", "t1"]


@pytest.mark.parametrize(
    "bad",
    [
        {"Accept": "text/plain"},
        {"content-type": "text/plain"},
        {"bad name": "x"},
        {"x-a": "line\r\nbreak"},
        {"x-a": 1},
    ],
)
def test_static_and_callable_headers_are_validated(bad):
    with pytest.raises(ValueError):
        LocalClient(ENDPOINT, headers=bad)
    client = LocalClient(ENDPOINT, headers=lambda: bad)
    with pytest.raises(ValueError, match="headers callable"):
        client._get_headers()


def test_headers_replace_same_named_defaults_whatever_the_casing():
    client = LocalClient(ENDPOINT, headers={"Ctx-Dataspace-Ds_Name": "a", "authorization": "Bearer x"})
    headers = client._get_headers()
    assert [k for k in headers if k.lower() == "ctx-dataspace-ds_name"] == ["Ctx-Dataspace-Ds_Name"]
    assert [k for k in headers if k.lower() == "authorization"] == ["authorization"]
    assert headers["authorization"] == "Bearer x"


def test_headers_callable_failure_is_a_driver_error_without_leaking_its_message():
    def boom():
        raise RuntimeError("secret-user-123")

    client = LocalClient(ENDPOINT, headers=boom)
    with pytest.raises(sfdc.InterfaceError, match="RuntimeError") as info:
        client._get_headers()
    assert "secret-user-123" not in str(info.value)


def test_plain_http_to_a_non_loopback_host_warns():
    with pytest.warns(UserWarning, match="plain http"):
        LocalClient("http://hyper.internal:8080")
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        LocalClient("http://localhost:8080")
        LocalClient("https://hyper.internal")
    assert not seen


def test_none_auth_needs_an_endpoint_and_takes_no_credentials():
    with pytest.raises(ValueError, match="tenant_endpoint"):
        sfdc.connect(auth_type="none")
    with pytest.raises(ValueError, match="no credentials"):
        sfdc.connect(auth_type="none", tenant_endpoint=ENDPOINT, password="x")


def test_headers_and_databases_are_rejected_for_other_auth_types():
    with pytest.raises(ValueError, match='auth_type="none"'):
        sfdc.connect(auth_type="cdp_token", cdp_token="t", tenant_endpoint="t.example.com", headers={"a": "b"})
