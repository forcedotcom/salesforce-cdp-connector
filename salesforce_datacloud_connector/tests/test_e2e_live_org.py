"""
Live-org end-to-end test, modelled on datacloud-jdbc's ShadedJarIntegrationTest.

It checks that the connector can authenticate to a real Data Cloud tenant and run
a query. CI runs it from the source checkout.

CI supplies secrets for the jwt flow, which External Client Apps support:

  DATACLOUD_LOGIN_URL        login domain of the org's environment, or its My Domain URL
                             (default https://login.salesforce.com)
  DATACLOUD_USERNAME         username of a user the app pre-authorizes
  DATACLOUD_CLIENT_ID        External Client App consumer key
  DATACLOUD_JWT_PRIVATE_KEY  private key matching the app's certificate (PEM text or file path)

When the CI environment variable is set, missing jwt settings fail the test
instead of skipping it, so a broken secrets setup cannot pass as green.

The other flows run only when their variables are set, and skip otherwise:

  client_credentials  DATACLOUD_ORG_DOMAIN_URL, DATACLOUD_CLIENT_ID, DATACLOUD_CLIENT_SECRET
  refresh_token       DATACLOUD_REFRESH_TOKEN, DATACLOUD_CLIENT_ID, DATACLOUD_CLIENT_SECRET,
                      and DATACLOUD_LOGIN_URL

DATACLOUD_DATASPACE is optional for every flow.

Run locally:

  uv run pytest -m e2e tests/test_e2e_live_org.py
"""

import os
import time
from importlib.metadata import version

import pytest

import salesforce_datacloud_connector as sfdc

pytestmark = pytest.mark.e2e

DEFAULT_LOGIN_URL = "https://login.salesforce.com"

# The flow CI has secrets for. Only this one fails, rather than skips, under CI.
CI_FLOW = "jwt"

# Some test environments' OAuth endpoints intermittently answer
# HTTP 400 {"error": "unknown_error", "error_description": "retry your request"}.
# HTTP 400 is not retriable, so the driver is right not to retry it; this test
# retries that one response, for at most this long, so it does not fail CI.
TRANSIENT_OAUTH_RETRY_SECONDS = 60.0


def _env(name):
    return os.environ.get(name, "")


def _https_url(host_or_url):
    """Accept a bare host or a URL, as copied from the org's My Domain setting."""
    return host_or_url if "://" in host_or_url else f"https://{host_or_url}"


def _missing_settings(flow, message):
    """Fail under CI for the flow CI has secrets for; skip otherwise."""
    if flow == CI_FLOW and _env("CI"):
        pytest.fail(message)
    pytest.skip(message)


def _connect_kwargs(flow):
    """Return connect() arguments for flow, or fail/skip the test if its settings are missing."""
    client_id = _env("DATACLOUD_CLIENT_ID")
    dataspace = _env("DATACLOUD_DATASPACE") or None
    login_url = _https_url(_env("DATACLOUD_LOGIN_URL") or DEFAULT_LOGIN_URL)

    if flow == "jwt":
        username = _env("DATACLOUD_USERNAME")
        private_key = _env("DATACLOUD_JWT_PRIVATE_KEY")
        if not (username and private_key and client_id):
            _missing_settings(flow, "jwt needs DATACLOUD_USERNAME, DATACLOUD_JWT_PRIVATE_KEY and DATACLOUD_CLIENT_ID")
        return {
            "auth_type": "jwt",
            "login_url": login_url,
            "username": username,
            "jwt_private_key": private_key,
            "client_id": client_id,
            "dataspace": dataspace,
        }

    if flow == "client_credentials":
        org_domain_url = _env("DATACLOUD_ORG_DOMAIN_URL")
        client_secret = _env("DATACLOUD_CLIENT_SECRET")
        if not (org_domain_url and client_id and client_secret):
            _missing_settings(
                flow,
                "client_credentials needs DATACLOUD_ORG_DOMAIN_URL, DATACLOUD_CLIENT_ID and DATACLOUD_CLIENT_SECRET",
            )
        return {
            "auth_type": "client_credentials",
            "login_url": _https_url(org_domain_url),
            "client_id": client_id,
            "client_secret": client_secret,
            "dataspace": dataspace,
        }

    if flow == "refresh_token":
        refresh_token = _env("DATACLOUD_REFRESH_TOKEN")
        client_secret = _env("DATACLOUD_CLIENT_SECRET")
        if not (refresh_token and client_id and client_secret):
            _missing_settings(
                flow, "refresh_token needs DATACLOUD_REFRESH_TOKEN, DATACLOUD_CLIENT_ID and DATACLOUD_CLIENT_SECRET"
            )
        return {
            "auth_type": "refresh_token",
            "login_url": login_url,
            "refresh_token": refresh_token,
            "client_id": client_id,
            "client_secret": client_secret,
            "dataspace": dataspace,
        }

    raise AssertionError(f"Unhandled auth flow: {flow}")


def _is_transient_oauth_error(error):
    while error is not None:
        message = str(error)
        if "HTTP 400" in message and "retry your request" in message:
            return True
        error = error.__cause__
    return False


def _select_one(connect_kwargs):
    with sfdc.connect(**connect_kwargs) as conn:
        assert not conn.closed
        cursor = conn.cursor()
        cursor.execute("SELECT 1 AS test_column")
        return cursor.fetchone(), cursor.description


def _select_one_with_retry(connect_kwargs):
    deadline = time.monotonic() + TRANSIENT_OAUTH_RETRY_SECONDS
    delay = 1.0
    while True:
        try:
            return _select_one(connect_kwargs)
        except sfdc.OperationalError as error:
            remaining = deadline - time.monotonic()
            if not _is_transient_oauth_error(error) or remaining <= 0:
                raise
            time.sleep(min(delay, remaining))
            delay = min(delay * 2, 15.0)


def test_package_loads():
    """The package imports, exposes connect(), and reports its own version."""
    assert sfdc.apilevel == "2.0"
    assert callable(sfdc.connect)
    assert sfdc.__version__ == version("salesforce-datacloud-connector")


# jwt runs first: External Client Apps support it, and it is the flow CI covers.
# The deprecated username_password flow is left out on purpose.
@pytest.mark.parametrize("flow", ["jwt", "client_credentials", "refresh_token"])
def test_connect_and_query(flow):
    """Authenticate with flow, then run a query end to end against the live tenant."""
    row, description = _select_one_with_retry(_connect_kwargs(flow))

    assert row == (1,)
    assert description[0][0] == "test_column"
