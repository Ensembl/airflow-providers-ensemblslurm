"""Tests for the Slurm connection helpers (ensemblslurm.hooks.slurm)."""

import asyncio
import json
from unittest import mock

import pytest
from airflow.sdk import Connection
from airflow.sdk.exceptions import AirflowNotFoundException

from ensemblslurm import get_provider_info
from ensemblslurm.hooks.slurm import (
    DEFAULT_SLURM_CONN_ID,
    SlurmHook,
    aget_slurm_connection,
    get_slurm_connection,
    settings_from_connection,
    slurm_conn_id_for,
)


def _conn(**kwargs):
    defaults = dict(conn_id="slurm_jwt_vinay", conn_type="slurm")
    defaults.update(kwargs)
    return Connection(**defaults)


@pytest.mark.parametrize("username, conn_id", [
    ("ens2020", "slurm_jwt_ens2020"),
    ("Vinay", "slurm_jwt_vinay"),
    ("vinay.k@ebi.ac.uk", "slurm_jwt_vinay_k_ebi_ac_uk"),
    ("ens-test", "slurm_jwt_ens_test"),
])
def test_slurm_conn_id_for(username, conn_id):
    assert slurm_conn_id_for(username) == conn_id


def test_default_conn_id():
    assert DEFAULT_SLURM_CONN_ID == "slurm_jwt_ens2020"


def test_settings_from_slurm_connection():
    settings = settings_from_connection(_conn(
        host="https://codon-slurm-restd.ebi.ac.uk/", login="vinay", password="jwt-vinay",
        extra=json.dumps({"api_version": "0.0.41"}),
    ))

    assert settings.conn_id == "slurm_jwt_vinay"
    assert settings.url == "https://codon-slurm-restd.ebi.ac.uk"
    assert settings.user == "vinay"
    assert settings.token == "jwt-vinay"
    assert settings.api_version == "0.0.41"


def test_settings_from_http_connection_without_scheme_in_host():
    """An `http` connection may keep the scheme in Schema and the port separately."""
    settings = settings_from_connection(_conn(
        conn_type="http", host="slurm.example.org", schema="http", port=6820, login="vinay", password="t",
    ))

    assert settings.url == "http://slurm.example.org:6820"


def test_empty_fields_are_none():
    settings = settings_from_connection(_conn())

    assert (settings.url, settings.user, settings.token, settings.api_version) == (None, None, None, None)


def test_repr_hides_token():
    settings = settings_from_connection(_conn(login="vinay", password="secret-jwt"))

    assert "secret-jwt" not in repr(settings)


@mock.patch("ensemblslurm.hooks.slurm.BaseHook.get_connection")
def test_get_slurm_connection(get_connection):
    get_connection.return_value = _conn(login="vinay", password="jwt")

    assert get_slurm_connection("slurm_jwt_vinay").token == "jwt"
    get_connection.assert_called_once_with("slurm_jwt_vinay")


@mock.patch("ensemblslurm.hooks.slurm.BaseHook.get_connection", side_effect=AirflowNotFoundException("nope"))
def test_get_slurm_connection_missing_returns_none(get_connection):
    assert get_slurm_connection("slurm_jwt_nobody") is None


@mock.patch("ensemblslurm.hooks.slurm.BaseHook.get_connection", side_effect=RuntimeError("API down"))
def test_get_slurm_connection_other_errors_raise(get_connection):
    with pytest.raises(RuntimeError):
        get_slurm_connection("slurm_jwt_vinay")


def test_aget_slurm_connection():
    async def aget(conn_id):
        if conn_id == "slurm_jwt_vinay":
            return _conn(login="vinay", password="jwt")
        raise AirflowNotFoundException(conn_id)

    with mock.patch("ensemblslurm.hooks.slurm.BaseHook.aget_connection", side_effect=aget):
        assert asyncio.run(aget_slurm_connection("slurm_jwt_vinay")).token == "jwt"
        assert asyncio.run(aget_slurm_connection("slurm_jwt_nobody")) is None


def test_hook_ui_fields_and_registration():
    behaviour = SlurmHook.get_ui_field_behaviour()

    assert behaviour["relabeling"] == {"host": "Slurmrestd URL", "login": "Slurm user", "password": "Slurm JWT"}
    assert SlurmHook.conn_type == "slurm"
    assert {"connection-type": "slurm", "hook-class-name": "ensemblslurm.hooks.slurm.SlurmHook"} in (
        get_provider_info()["connection-types"]
    )


# ---------------------------------------------------------------------------
# JWT owner (sun) / expiry (exp) checks
# ---------------------------------------------------------------------------

import base64 as _b64
import time as _time

from airflow.exceptions import AirflowException

from ensemblslurm.hooks.slurm import check_slurm_token, jwt_claims


def make_jwt(**claims):
    """An unsigned Slurm-style JWT; only the payload matters for these checks."""
    def part(data):
        return _b64.urlsafe_b64encode(json.dumps(data).encode()).decode().rstrip("=")
    return f"{part({'alg': 'HS256', 'typ': 'JWT'})}.{part(claims)}.signature"


NOW = 1_800_000_000
DAY = 86400


def test_jwt_claims_decodes_payload():
    assert jwt_claims(make_jwt(sun="ens2020", exp=NOW)) == {"sun": "ens2020", "exp": NOW}


@pytest.mark.parametrize("token", [None, "", "not-a-jwt", "a.b", "a.!!!.c", "a." + _b64.urlsafe_b64encode(b"[1]").decode() + ".c"])
def test_jwt_claims_not_a_jwt(token):
    assert jwt_claims(token) == {}


def test_valid_token_passes(caplog):
    with caplog.at_level("WARNING"):
        check_slurm_token(make_jwt(sun="compara", exp=NOW + 60 * DAY), "compara", "connection 'x'", now=NOW)

    assert not caplog.records


def test_wrong_owner_fails():
    with pytest.raises(AirflowException, match="belongs to 'ens2020', not 'compara'"):
        check_slurm_token(make_jwt(sun="ens2020", exp=NOW + 60 * DAY), "compara", "connection 'x'", now=NOW)


def test_expired_token_fails():
    with pytest.raises(AirflowException, match="expired at"):
        check_slurm_token(make_jwt(sun="compara", exp=NOW - 1), "compara", "connection 'x'", now=NOW)


def test_token_near_expiry_warns(caplog):
    with caplog.at_level("WARNING"):
        check_slurm_token(make_jwt(sun="compara", exp=NOW + 3 * DAY), "compara", "connection 'x'", now=NOW)

    assert any("expires at" in r.message and "3.0 days" in r.message for r in caplog.records)


def test_non_strict_only_warns(caplog):
    """The environment fallback keeps its old behaviour: problems are logged, not raised."""
    with caplog.at_level("WARNING"):
        check_slurm_token(make_jwt(sun="ens2020", exp=NOW - 1), "ensops", "environment", strict=False, now=NOW)

    messages = " ".join(r.message for r in caplog.records)
    assert "belongs to 'ens2020', not 'ensops'" in messages
    assert "expired at" in messages


def test_not_a_jwt_only_warns(caplog):
    with caplog.at_level("WARNING"):
        check_slurm_token("opaque-token", "compara", "connection 'x'", now=NOW)

    assert any("not a JWT" in r.message for r in caplog.records)


def test_token_never_logged(caplog):
    token = make_jwt(sun="ens2020", exp=NOW + DAY)
    with caplog.at_level("WARNING"):
        check_slurm_token(token, "ensops", "environment", strict=False, now=NOW)

    assert all(token not in r.getMessage() for r in caplog.records)


def test_uses_current_time_by_default():
    with pytest.raises(AirflowException, match="expired"):
        check_slurm_token(make_jwt(sun="a", exp=int(_time.time()) - 10), "a", "connection 'x'")
