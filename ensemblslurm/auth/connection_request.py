"""
Tell the auth manager what a POST to the connections API is for.

Airflow checks `POST /api/v2/connections` (create), `/connections/defaults` and `/connections/test` with
`is_authorized_connection(method="POST", details=ConnectionDetails(conn_id=None))`: the id of a new
connection is only in the JSON body. Without it, EnsemblFabAuthManager could not stop a user creating a
connection under another name, for example a not-yet-created `objectscale_default` pointing at their
own endpoint.

This middleware labels each such request in a context variable (and, for a create, the connection_id
from the body, which it replays unchanged). It makes no decision itself; if it is not installed, the
auth manager refuses these requests for non-admins.
"""

import json
import re
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Optional

from airflow.plugins_manager import AirflowPlugin

_CONNECTIONS_POST = re.compile(r"/api/v2/connections(?:/(?P<action>[^/]+))?/?$")
_MAX_BODY_BYTES = 1024 * 1024  # a connection is a few KB; do not buffer anything bigger

CREATE = "create"  # POST /connections: connection_id from the body
DEFAULTS = "defaults"  # POST /connections/defaults: creates Airflow's default connections
OTHER = "other"  # POST /connections/test: tests the submitted data, stores nothing


@dataclass(frozen=True)
class ConnectionPost:
    kind: str
    connection_id: Optional[str] = None  # create only; None if the body has no readable connection_id


_current: ContextVar[Optional[ConnectionPost]] = ContextVar("ensemblslurm_connection_post", default=None)


def current_connection_post() -> Optional[ConnectionPost]:
    """The label of the current connections-API POST, or None outside one (or without the middleware)."""
    return _current.get()


def _connection_id_from_body(body: bytes) -> Optional[str]:
    try:
        data = json.loads(body or b"null")
    except ValueError:
        return None
    if isinstance(data, dict) and isinstance(data.get("connection_id"), str):
        return data["connection_id"]
    return None


class ConnectionPostMiddleware:
    """Pure ASGI middleware; touches only POSTs to the connections API."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        match = None
        if scope.get("type") == "http" and scope.get("method") == "POST":
            match = _CONNECTIONS_POST.search(scope.get("path", ""))
        if not match:
            await self.app(scope, receive, send)
            return

        action = match.group("action")
        if action == "defaults":
            label = ConnectionPost(DEFAULTS)
        elif action is not None:
            label = ConnectionPost(OTHER)
        else:
            receive, connection_id = await self._read_connection_id(receive)
            label = ConnectionPost(CREATE, connection_id)

        token = _current.set(label)
        try:
            await self.app(scope, receive, send)
        finally:
            _current.reset(token)

    @staticmethod
    async def _read_connection_id(receive):
        """Buffer the body, return a receive() that replays it, and the connection_id it names."""
        messages = []
        body = b""
        while True:
            message = await receive()
            messages.append(message)
            if message.get("type") != "http.request":
                break
            body += message.get("body", b"")
            if not message.get("more_body", False) or len(body) > _MAX_BODY_BYTES:
                break

        async def replay():
            if messages:
                return messages.pop(0)
            return await receive()

        connection_id = _connection_id_from_body(body) if len(body) <= _MAX_BODY_BYTES else None
        return replay, connection_id


class EnsemblSlurmAuthPlugin(AirflowPlugin):
    """Registered through the provider's get_provider_info(); only the API server uses the middleware."""

    name = "ensemblslurm_auth"
    fastapi_root_middlewares = [
        {
            "name": "ensemblslurm-connection-post",
            "middleware": ConnectionPostMiddleware,
            "args": [],
            "kwargs": {},
        }
    ]
