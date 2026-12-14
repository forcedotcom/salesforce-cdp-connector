"""Tests for the direct Query Service client and the QueryClient seam."""

import json
from unittest.mock import patch

import pyarrow as pa
import pytest
import requests
import responses

import salesforce_datacloud_connector as sfdc
from salesforce_datacloud_connector.api.client import DataCloudQueryClient
from salesforce_datacloud_connector.api.protocol import QueryClient
from salesforce_datacloud_connector.api.query_service_client import QueryServiceClient
from salesforce_datacloud_connector.connection import Connection
from salesforce_datacloud_connector.http_options import HttpOptions

from ._arrow_fixtures import build_arrow_ipc_bytes

ENDPOINT = "http://localhost:8080"
TENANT = "a360/env/abc"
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
def test_connect_query_service_runs_a_query_with_context_headers_and_databases():
    _add_query_response()
    dbs = [{"path": "/tmp/x.hyper", "alias": "x"}]
    conn = sfdc.connect_query_service(ENDPOINT, TENANT, user_id="u1", dataspace="ds1", databases=dbs)
    cur = conn.cursor()
    cur.execute("select id from x.public.t")

    assert cur.fetchall() == [(1,), (2,)]
    request = responses.calls[0].request
    assert request.url == f"{ENDPOINT}/v3/query"
    assert request.headers["ctx-tenant-id"] == TENANT
    assert request.headers["ctx-user-id"] == "u1"
    assert request.headers["dataspace"] == "ds1"
    assert request.headers["ctx-dataspace-ds_name"] == "ds1"
    assert json.loads(request.body)["databases"] == dbs
    conn.close()


@responses.activate
def test_databases_are_omitted_when_not_given_and_defaults_apply():
    _add_query_response()
    conn = sfdc.connect_query_service(ENDPOINT + "/", TENANT)
    conn.cursor().execute("select 1")

    request = responses.calls[0].request
    assert "databases" not in json.loads(request.body)
    assert request.headers["ctx-user-id"] == "tester"
    assert request.headers["dataspace"] == "default"


def test_databases_list_is_copied():
    dbs = [{"path": "/tmp/x.hyper", "alias": "x"}]
    client = QueryServiceClient(ENDPOINT, TENANT, databases=dbs)
    dbs[0]["alias"] = "changed"
    assert client._extra_body() == {"databases": [{"path": "/tmp/x.hyper", "alias": "x"}]}


def test_endpoint_needs_a_scheme():
    with pytest.raises(ValueError, match="explicit scheme"):
        QueryServiceClient("localhost:8080", TENANT)


def test_both_clients_satisfy_the_protocol():
    assert isinstance(QueryServiceClient(ENDPOINT, TENANT), QueryClient)
    assert isinstance(DataCloudQueryClient("https://t.example.com", lambda: "tok"), QueryClient)


def test_cloud_client_is_unchanged():
    client = DataCloudQueryClient("https://t.example.com", lambda: "tok", dataspace="ds1")
    headers = client._get_headers()
    assert client._base_url == "https://t.example.com/api/v3/query"
    assert headers["ctx-dataspace-ds_name"] == "ds1"
    assert not {"dataspace", "ctx-tenant-id", "ctx-user-id"} & headers.keys()
    assert client._extra_body() == {}


def test_connection_uses_the_given_client():
    client = QueryServiceClient(ENDPOINT, TENANT)
    conn = Connection(client=client)
    assert conn._client is client
    conn.close()
    assert conn.closed


def test_connection_closes_its_own_session_but_not_the_callers():
    own = sfdc.connect_query_service(ENDPOINT, TENANT)
    own_session = own._client._http.session
    with patch.object(own_session, "close") as own_close:
        own.close()
    own_close.assert_called_once()

    mine = requests.Session()
    conn = sfdc.connect_query_service(ENDPOINT, TENANT, http=HttpOptions(session=mine))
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
