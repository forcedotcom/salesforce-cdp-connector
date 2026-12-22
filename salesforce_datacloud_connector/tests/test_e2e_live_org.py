"""
Live-org integration test for the installed package, modelled on datacloud-jdbc's
ShadedJarIntegrationTest.

It checks that the package as installed can authenticate to a real Data Cloud
tenant and run a query. CI runs it against the built wheel in a clean virtualenv,
outside the source tree, so it also catches packaging mistakes: a module left out
of the wheel, or a runtime import of a dev-only dependency.

CI supplies secrets for the client_credentials flow only:

  DATACLOUD_ORG_DOMAIN_URL  org My Domain URL or host (e.g. https://example.my.salesforce.com)
  DATACLOUD_CLIENT_ID       connected app client id
  DATACLOUD_CLIENT_SECRET   connected app client secret

When the CI environment variable is set, missing client_credentials settings fail
the test instead of skipping it, so a broken secrets setup cannot pass as green.

The other flows run only when their variables are set, and skip otherwise:

  jwt            DATACLOUD_USERNAME, DATACLOUD_JWT_PRIVATE_KEY (PEM text or file path), DATACLOUD_CLIENT_ID
  refresh_token  DATACLOUD_REFRESH_TOKEN, DATACLOUD_CLIENT_ID, DATACLOUD_CLIENT_SECRET

Both use DATACLOUD_LOGIN_URL (default https://login.salesforce.com).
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


def _connect_kwargs(flow):
    """Return connect() arguments for flow, or fail/skip the test if its settings are missing."""
    client_id = _env("DATACLOUD_CLIENT_ID")
    dataspace = _env("DATACLOUD_DATASPACE") or None

    if flow == "client_credentials":
        org_domain_url = _env("DATACLOUD_ORG_DOMAIN_URL")
        client_secret = _env("DATACLOUD_CLIENT_SECRET")
        if not (org_domain_url and client_id and client_secret):
            message = (
                "client_credentials needs DATACLOUD_ORG_DOMAIN_URL, DATACLOUD_CLIENT_ID and DATACLOUD_CLIENT_SECRET"
            )
            if _env("CI"):
                pytest.fail(message)
            pytest.skip(message)
        return {
            "auth_type": "client_credentials",
            "login_url": _https_url(org_domain_url),
            "client_id": client_id,
            "client_secret": client_secret,
            "dataspace": dataspace,
        }

    login_url = _env("DATACLOUD_LOGIN_URL") or DEFAULT_LOGIN_URL

    if flow == "jwt":
        username = _env("DATACLOUD_USERNAME")
        private_key = _env("DATACLOUD_JWT_PRIVATE_KEY")
        if not (username and private_key and client_id):
            pytest.skip("jwt needs DATACLOUD_USERNAME, DATACLOUD_JWT_PRIVATE_KEY and DATACLOUD_CLIENT_ID")
        return {
            "auth_type": "jwt",
            "login_url": login_url,
            "username": username,
            "jwt_private_key": private_key,
            "client_id": client_id,
            "dataspace": dataspace,
        }

    if flow == "refresh_token":
        refresh_token = _env("DATACLOUD_REFRESH_TOKEN")
        client_secret = _env("DATACLOUD_CLIENT_SECRET")
        if not (refresh_token and client_id and client_secret):
            pytest.skip("refresh_token needs DATACLOUD_REFRESH_TOKEN, DATACLOUD_CLIENT_ID and DATACLOUD_CLIENT_SECRET")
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


def test_installed_package_loads():
    """The installed package imports, exposes connect(), and reports its own version."""
    assert sfdc.apilevel == "2.0"
    assert callable(sfdc.connect)
    assert sfdc.__version__ == version("salesforce-datacloud-connector")


# client_credentials runs first: it is the recommended flow and the one CI covers.
# The deprecated username_password flow is left out on purpose.
@pytest.mark.parametrize("flow", ["client_credentials", "jwt", "refresh_token"])
def test_connect_and_query(flow):
    """Authenticate with flow, then run a query end to end against the live tenant."""
    row, description = _select_one_with_retry(_connect_kwargs(flow))

    assert row == (1,)
    assert description[0][0] == "test_column"
