"""
FAB auth manager where each non-admin user sees and manages only their own Slurm connection.

Users are created per team (ens2020, ensftp, compara, ...). User `compara` can list, create, edit, test
and delete exactly one connection, `slurm_jwt_compara`; every other connection is hidden from them.
Users with a role listed in `[ensemblslurm] connection_admin_roles` (default: Admin) keep FAB's normal
behaviour and see every connection.

A user still needs FAB permissions on Connections (menu access, can_read / can_create / can_edit /
can_delete) for their role; this class only narrows them, it never grants more.

This covers the UI and the REST API. A running task fetches connections through the Execution API,
which does not consult the auth manager: any DAG can still name any connection id.

Enable with:  AIRFLOW__CORE__AUTH_MANAGER=ensemblslurm.auth.fab_auth_manager.EnsemblFabAuthManager
"""

import logging
from typing import Optional, Set

from airflow.configuration import conf
from airflow.models.connection import Connection
from airflow.providers.fab.auth_manager.fab_auth_manager import FabAuthManager
from airflow.utils.session import NEW_SESSION, provide_session
from sqlalchemy import select

from ensemblslurm.auth.connection_request import CREATE, OTHER, current_connection_post
from ensemblslurm.hooks.slurm import slurm_conn_id_for

log = logging.getLogger(__name__)


class EnsemblFabAuthManager(FabAuthManager):
    @staticmethod
    def own_connection_id(user) -> str:
        """slurm_jwt_<username>: the only connection a non-admin user may see or change."""
        return slurm_conn_id_for(user.get_name())

    @staticmethod
    def _admin_roles() -> Set[str]:
        raw = conf.get("ensemblslurm", "connection_admin_roles", fallback="Admin")
        return {role.strip() for role in raw.split(",") if role.strip()}

    def is_connection_admin(self, user) -> bool:
        admin_roles = self._admin_roles()
        return any(getattr(role, "name", None) in admin_roles for role in (getattr(user, "roles", None) or []))

    def is_authorized_connection(self, *, method, user, details=None) -> bool:
        # FAB's role check first: this class only ever narrows it.
        if not super().is_authorized_connection(method=method, user=user, details=details):
            return False
        if self.is_connection_admin(user):
            return True

        conn_id: Optional[str] = details.conn_id if details else None
        if conn_id is not None:
            return conn_id == self.own_connection_id(user)

        if method == "GET":
            # The Connections page / list endpoint; the list itself is filtered by get_authorized_connections.
            return True
        if method == "POST":
            post = current_connection_post()
            if post is None:
                log.error(
                    "Refusing a connection POST without a connection id: the ensemblslurm_auth plugin "
                    "(ConnectionPostMiddleware) is not loaded in the API server"
                )
                return False
            if post.kind == CREATE:
                return post.connection_id == self.own_connection_id(user)
            return post.kind == OTHER  # /test: allowed; /defaults: admins only
        return False  # PUT / DELETE without an id

    @provide_session
    def get_authorized_connections(self, *, user, method="GET", session=NEW_SESSION) -> Set[str]:
        if self.is_connection_admin(user):
            return super().get_authorized_connections(user=user, method=method, session=session)
        if not super().is_authorized_connection(method=method, user=user):
            return set()
        own = self.own_connection_id(user)
        return set(session.execute(select(Connection.conn_id).where(Connection.conn_id == own)).scalars())
