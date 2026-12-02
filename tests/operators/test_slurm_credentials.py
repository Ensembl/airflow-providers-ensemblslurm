"""
Which Slurm user and JWT an operator uses: slurm_conn_id from the DAG / YAML, else the slurm_jwt_ens2020
connection, else the SLURM_USER / SLURM_JWT_<USER> / SLURM_JWT environment (the pre-connection behaviour).
"""

import os
from unittest.mock import Mock, patch

import pytest
from airflow.exceptions import AirflowException
from airflow.sdk.exceptions import TaskDeferred

from ensemblslurm.hooks.slurm import SlurmConnectionSettings
from ensemblslurm.operators.ensembl_bash import EnsemblBashOperator
from ensemblslurm.operators.nextflow import NextflowOperator

URL = "https://codon-slurm-restd.ebi.ac.uk"


def _settings(conn_id, user, token="conn-token", url=URL, api_version=None):
    return SlurmConnectionSettings(conn_id=conn_id, url=url, user=user, token=token, api_version=api_version)


CONNECTIONS = {
    "slurm_jwt_ens2020": _settings("slurm_jwt_ens2020", "ens2020", token="ens2020-conn-token"),
    "slurm_jwt_vinay": _settings(
        "slurm_jwt_vinay", "vinay", token="vinay-conn-token", url="https://other-slurm.ebi.ac.uk", api_version="0.0.41"
    ),
    "slurm_jwt_no_token": _settings("slurm_jwt_no_token", "vinay", token=None),
}


@pytest.fixture
def connections():
    """Patch the connection lookup; tests add or remove entries from the returned dict."""
    available = dict(CONNECTIONS)
    with patch(
        "ensemblslurm.operators.ensembl_bash.get_slurm_connection", side_effect=lambda conn_id: available.get(conn_id)
    ) as lookup:
        lookup.available = available
        yield lookup


@pytest.fixture
def factory():
    with patch("ensemblslurm.operators.ensembl_bash.SlurmClientFactory") as factory:
        yield factory


def _operator(**kwargs):
    return EnsemblBashOperator(task_id="t", bash_command="echo hi", **kwargs)


def _resolved(operator):
    operator._resolve_slurm_credentials()
    return operator.slurm_config


@patch.dict(os.environ, {}, clear=True)
def test_dag_imports_without_any_token(factory, connections):
    """No token at parse time is fine now; it is only required when the task runs."""
    operator = _operator()

    connections.available.clear()
    with pytest.raises(AirflowException, match="Missing required SLURM configuration"):
        operator._resolve_slurm_credentials()


@patch.dict(os.environ, {"SLURM_JWT": "env-token"}, clear=True)
def test_no_connection_falls_back_to_environment(factory, connections):
    connections.available.clear()
    operator = _operator()

    config = _resolved(operator)

    assert (config.user, config.token) == ("ens2020", "env-token")
    assert operator.slurm_conn_id_used is None


@patch.dict(os.environ, {"SLURM_JWT": "env-token"}, clear=True)
def test_default_connection_used_when_present(factory, connections):
    operator = _operator()

    config = _resolved(operator)

    assert (config.user, config.token, config.url) == ("ens2020", "ens2020-conn-token", URL)
    assert operator.slurm_conn_id_used == "slurm_jwt_ens2020"
    connections.assert_called_once_with("slurm_jwt_ens2020")
    # the client is rebuilt with the connection's credentials
    assert factory.return_value.create_client.call_args.args[0].token == "ens2020-conn-token"


@patch.dict(os.environ, {"SLURM_USER": "ensops", "SLURM_JWT_ENSOPS": "ensops-env-token"}, clear=True)
def test_non_admin_user_without_connection_fails(factory, connections):
    """Only the admin account (ens2020) may use the SLURM_JWT* environment variables."""
    operator = _operator()

    with pytest.raises(AirflowException, match="No Slurm connection for Slurm user 'ensops': create 'slurm_jwt_ensops'"):
        operator._resolve_slurm_credentials()
    connections.assert_called_once_with("slurm_jwt_ensops")


@patch.dict(os.environ, {"SLURM_JWT": "env-token"}, clear=True)
def test_explicit_non_admin_slurm_user_without_connection_fails(factory, connections):
    operator = _operator(slurm_user="ensops")

    with pytest.raises(AirflowException, match="create 'slurm_jwt_ensops'"):
        operator._resolve_slurm_credentials()


@patch.dict(os.environ, {"SLURM_USER": "ensops"}, clear=True)
def test_non_admin_user_connection_found_by_slurm_user(factory, connections):
    """Without slurm_conn_id, a non-admin user's connection is slurm_jwt_<slurm user>."""
    connections.available["slurm_jwt_ensops"] = _settings("slurm_jwt_ensops", "ensops", token="ensops-conn-token")
    operator = _operator()

    config = _resolved(operator)

    assert (config.user, config.token) == ("ensops", "ensops-conn-token")
    assert operator.slurm_conn_id_used == "slurm_jwt_ensops"


@patch.dict(os.environ, {"SLURM_USER": "ensops"}, clear=True)
def test_derived_connection_with_other_login_fails(factory, connections):
    connections.available["slurm_jwt_ensops"] = _settings("slurm_jwt_ensops", "ens2020")
    operator = _operator()

    with pytest.raises(AirflowException, match="has login 'ens2020', but this task runs as 'ensops'"):
        operator._resolve_slurm_credentials()


@patch.dict(
    os.environ,
    {"SLURM_USER": "ensops", "SLURM_JWT_ENSOPS": "ensops-env-token",
     "AIRFLOW__ENSEMBLSLURM__ENV_FALLBACK_SLURM_USERS": "ens2020, ensops"},
    clear=True,
)
def test_env_fallback_users_configurable(factory, connections):
    operator = _operator()

    config = _resolved(operator)

    assert (config.user, config.token) == ("ensops", "ensops-env-token")
    assert operator.slurm_conn_id_used is None


@patch.dict(os.environ, {"SLURM_JWT": "env-token"}, clear=True)
def test_explicit_connection(factory, connections):
    operator = _operator(slurm_conn_id="slurm_jwt_vinay")

    config = _resolved(operator)

    assert config.user == "vinay"
    assert config.token == "vinay-conn-token"
    assert config.url == "https://other-slurm.ebi.ac.uk"
    assert config.api_version == "0.0.41"
    # paths follow the connection's Slurm user
    assert config.env["HOME"] == "/homes/vinay"
    assert operator.cwd.endswith("/ensembl_airflow/vinay/")
    assert operator.slurm_conn_id_used == "slurm_jwt_vinay"


@patch.dict(os.environ, {"SLURM_JWT": "env-token"}, clear=True)
def test_explicit_settings_override_connection(factory, connections):
    operator = _operator(
        slurm_conn_id="slurm_jwt_vinay", slurm_uri="https://pinned.ebi.ac.uk", slurm_api_version="0.0.40", cwd="/my/cwd"
    )

    config = _resolved(operator)

    assert (config.url, config.api_version, config.cwd) == ("https://pinned.ebi.ac.uk", "0.0.40", "/my/cwd")
    assert config.token == "vinay-conn-token"


@patch.dict(os.environ, {"SLURM_JWT": "env-token"}, clear=True)
def test_explicit_connection_missing_fails(factory, connections):
    """A typo or a not-yet-created connection must not run the job with the environment's (ens2020) token."""
    operator = _operator(slurm_conn_id="slurm_jwt_nobody")

    with pytest.raises(AirflowException, match="'slurm_jwt_nobody' .* does not exist"):
        operator._resolve_slurm_credentials()


@patch.dict(os.environ, {"SLURM_JWT": "env-token"}, clear=True)
def test_explicit_slurm_user_must_match_connection(factory, connections):
    operator = _operator(slurm_conn_id="slurm_jwt_vinay", slurm_user="ensops")

    with pytest.raises(AirflowException, match="does not match the login 'vinay'"):
        operator._resolve_slurm_credentials()


@patch.dict(os.environ, {"SLURM_JWT": "env-token"}, clear=True)
def test_connection_without_token_is_an_error(factory, connections):
    operator = _operator(slurm_conn_id="slurm_jwt_no_token")

    with pytest.raises(AirflowException, match="needs Login .* and Password"):
        operator._resolve_slurm_credentials()


@patch.dict(os.environ, {"SLURM_JWT": "env-token"}, clear=True)
def test_explicit_slurm_jwt_skips_connections(factory, connections):
    operator = _operator(slurm_jwt="arg-token")

    config = _resolved(operator)

    assert config.token == "arg-token"
    connections.assert_not_called()


@patch.dict(os.environ, {"SLURM_JWT": "env-token"}, clear=True)
def test_default_lookup_error_falls_back_to_environment(factory):
    """For the admin account a lookup error falls back, as it did before connections existed."""
    with patch("ensemblslurm.operators.ensembl_bash.get_slurm_connection", side_effect=RuntimeError("API down")):
        operator = _operator()
        config = _resolved(operator)

    assert config.token == "env-token"


@patch.dict(os.environ, {"SLURM_USER": "ensops", "SLURM_JWT": "env-token"}, clear=True)
def test_lookup_error_for_non_admin_user_fails(factory):
    with patch("ensemblslurm.operators.ensembl_bash.get_slurm_connection", side_effect=RuntimeError("API down")):
        operator = _operator()
        with pytest.raises(AirflowException, match="Could not read Slurm connection 'slurm_jwt_ensops': API down"):
            operator._resolve_slurm_credentials()


@patch.dict(os.environ, {"SLURM_JWT": "env-token"}, clear=True)
def test_trigger_gets_connection_id_not_token(factory, connections):
    operator = _operator(slurm_conn_id="slurm_jwt_vinay")
    operator._resolve_slurm_credentials()

    with pytest.raises(TaskDeferred) as deferred:
        operator._defer_until_job_finishes(1, "job", "echo hi")

    trigger = deferred.value.trigger
    assert trigger.slurm_conn_id == "slurm_jwt_vinay"
    assert trigger.slurm_user == "vinay"
    assert "vinay-conn-token" not in str(trigger.serialize())


@patch.dict(os.environ, {"SLURM_JWT": "env-token"}, clear=True)
@patch("ensemblslurm.operators.nextflow.Variable")
def test_nextflow_operator_resolves_in_pre_execute(mock_variable, factory, connections):
    """Nextflow / Hive pre_execute go through _prepare_slurm_job, so they resolve too."""
    mock_variable.get.return_value = "ens-nf-weblog@2.10.2"
    operator = NextflowOperator(task_id="nf", bash_command="nextflow run main.nf", slurm_conn_id="slurm_jwt_vinay")
    ti = Mock(try_number=1, task_id="nf", dag_id="d", run_id="manual__20240101t123045")
    dag_run = Mock(conf={}, dag_id="d", run_id="manual__20240101t123045")
    context = {"dag_run": dag_run, "ti": ti, "task_instance": ti, "params": {}}

    operator.pre_execute(context)

    assert operator.slurm_config.user == "vinay"
    assert operator.slurm_conn_id_used == "slurm_jwt_vinay"
    assert "slurm_conn_id" in NextflowOperator.template_fields


# ---------------------------------------------------------------------------
# JWT owner / expiry: strict for connections, warnings only for the environment fallback
# ---------------------------------------------------------------------------

from tests.hooks.test_slurm_connection import make_jwt  # noqa: E402

FAR_FUTURE = 4_000_000_000  # year 2096


@patch.dict(os.environ, {"SLURM_JWT": "env-token"}, clear=True)
def test_connection_token_for_wrong_owner_fails(factory, connections):
    connections.available["slurm_jwt_compara"] = _settings(
        "slurm_jwt_compara", "compara", token=make_jwt(sun="ens2020", exp=FAR_FUTURE)
    )
    operator = _operator(slurm_conn_id="slurm_jwt_compara")

    with pytest.raises(AirflowException, match="belongs to 'ens2020', not 'compara'"):
        operator._resolve_slurm_credentials()


@patch.dict(os.environ, {"SLURM_JWT": "env-token"}, clear=True)
def test_expired_connection_token_fails(factory, connections):
    connections.available["slurm_jwt_compara"] = _settings(
        "slurm_jwt_compara", "compara", token=make_jwt(sun="compara", exp=1_000_000_000)
    )
    operator = _operator(slurm_conn_id="slurm_jwt_compara")

    with pytest.raises(AirflowException, match="expired at"):
        operator._resolve_slurm_credentials()


@patch.dict(os.environ, {"SLURM_JWT": "env-token"}, clear=True)
def test_valid_connection_token_used(factory, connections):
    token = make_jwt(sun="compara", exp=FAR_FUTURE)
    connections.available["slurm_jwt_compara"] = _settings("slurm_jwt_compara", "compara", token=token)
    operator = _operator(slurm_conn_id="slurm_jwt_compara")

    assert _resolved(operator).token == token


@patch.dict(os.environ, {"SLURM_JWT": make_jwt(sun="someone", exp=FAR_FUTURE)}, clear=True)
def test_environment_fallback_only_warns(factory, connections, caplog):
    """The admin account's environment fallback keeps its old behaviour; a wrong owner is only logged."""
    connections.available.clear()
    operator = _operator()

    with caplog.at_level("WARNING"):
        config = _resolved(operator)

    assert config.user == "ens2020"
    assert any("belongs to 'someone', not 'ens2020'" in r.message for r in caplog.records)
