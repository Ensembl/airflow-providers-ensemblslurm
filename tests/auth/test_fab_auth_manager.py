"""EnsemblFabAuthManager: a non-admin user sees and manages only slurm_jwt_<username>."""

from contextlib import contextmanager
from types import SimpleNamespace
from unittest import mock

import pytest

pytest.importorskip("airflow.providers.fab.auth_manager.fab_auth_manager")

from airflow.api_fastapi.auth.managers.models.resource_details import ConnectionDetails  # noqa: E402
from airflow.providers.fab.auth_manager.fab_auth_manager import FabAuthManager  # noqa: E402

from ensemblslurm.auth import connection_request  # noqa: E402
from ensemblslurm.auth.connection_request import CREATE, DEFAULTS, OTHER, ConnectionPost  # noqa: E402
from ensemblslurm.auth.fab_auth_manager import EnsemblFabAuthManager  # noqa: E402


def _user(name, *roles):
    return SimpleNamespace(get_name=lambda: name, roles=[SimpleNamespace(name=r) for r in roles])


COMPARA = _user("compara", "User", "SlurmConnections")
ADMIN = _user("admin", "Admin")


@pytest.fixture
def manager():
    with mock.patch.object(FabAuthManager, "is_authorized_connection", return_value=True) as fab_check:
        auth = EnsemblFabAuthManager.__new__(EnsemblFabAuthManager)  # no app/DB needed for these rules
        auth.fab_check = fab_check
        yield auth


@contextmanager
def _post(label):
    token = connection_request._current.set(label)
    try:
        yield
    finally:
        connection_request._current.reset(token)


def _allowed(auth, method, user, conn_id=None):
    details = ConnectionDetails(conn_id=conn_id) if conn_id is not None else None
    return auth.is_authorized_connection(method=method, user=user, details=details)


@pytest.mark.parametrize("method", ["GET", "PUT", "DELETE", "POST"])
def test_user_can_manage_own_connection(manager, method):
    assert _allowed(manager, method, COMPARA, "slurm_jwt_compara")


@pytest.mark.parametrize("conn_id", ["slurm_jwt_ens2020", "slurm_jwt_ensftp", "es_info", "objectscale_default"])
@pytest.mark.parametrize("method", ["GET", "PUT", "DELETE", "POST"])
def test_user_cannot_touch_other_connections(manager, method, conn_id):
    assert not _allowed(manager, method, COMPARA, conn_id)


def test_admin_keeps_fab_behaviour(manager):
    assert _allowed(manager, "DELETE", ADMIN, "slurm_jwt_compara")
    assert _allowed(manager, "GET", ADMIN, "es_info")


def test_fab_role_check_still_applies(manager):
    """This class only narrows FAB's permissions: no Connections permission, no access even to your own."""
    manager.fab_check.return_value = False

    assert not _allowed(manager, "GET", COMPARA, "slurm_jwt_compara")
    assert not _allowed(manager, "GET", ADMIN, "es_info")


def test_list_page_allowed(manager):
    assert _allowed(manager, "GET", COMPARA)


def test_create_only_own_name(manager):
    with _post(ConnectionPost(CREATE, "slurm_jwt_compara")):
        assert _allowed(manager, "POST", COMPARA)
    with _post(ConnectionPost(CREATE, "objectscale_default")):
        assert not _allowed(manager, "POST", COMPARA)
    with _post(ConnectionPost(CREATE, None)):
        assert not _allowed(manager, "POST", COMPARA)


def test_defaults_admin_only_and_test_allowed(manager):
    with _post(ConnectionPost(DEFAULTS)):
        assert not _allowed(manager, "POST", COMPARA)
        assert _allowed(manager, "POST", ADMIN)
    with _post(ConnectionPost(OTHER)):
        assert _allowed(manager, "POST", COMPARA)


def test_post_without_middleware_fails_closed(manager):
    assert not _allowed(manager, "POST", COMPARA)
    assert _allowed(manager, "POST", ADMIN)


@pytest.mark.parametrize("method", ["PUT", "DELETE"])
def test_write_without_id_refused(manager, method):
    assert not _allowed(manager, method, COMPARA)


def test_admin_roles_configurable(manager):
    ops = _user("opsperson", "Op")
    with mock.patch("ensemblslurm.auth.fab_auth_manager.conf.get", return_value="Admin, Op"):
        assert _allowed(manager, "GET", ops, "es_info")
    assert not _allowed(manager, "GET", ops, "es_info")


def test_username_normalised(manager):
    user = _user("Vinay.K@ebi.ac.uk", "User")

    assert manager.own_connection_id(user) == "slurm_jwt_vinay_k_ebi_ac_uk"
    assert _allowed(manager, "GET", user, "slurm_jwt_vinay_k_ebi_ac_uk")


def test_authorized_connection_list(manager):
    session = mock.Mock()
    session.execute.return_value.scalars.return_value = ["slurm_jwt_compara"]

    assert manager.get_authorized_connections(user=COMPARA, session=session) == {"slurm_jwt_compara"}
    query = str(session.execute.call_args.args[0].compile(compile_kwargs={"literal_binds": True}))
    assert "'slurm_jwt_compara'" in query

    manager.fab_check.return_value = False
    assert manager.get_authorized_connections(user=COMPARA, session=session) == set()


def test_admin_list_uses_fab(manager):
    with mock.patch.object(FabAuthManager, "get_authorized_connections", return_value={"a", "b"}) as fab_list:
        assert manager.get_authorized_connections(user=ADMIN, session=mock.Mock()) == {"a", "b"}
    fab_list.assert_called_once()
