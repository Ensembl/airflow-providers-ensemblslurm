"""
Slurm REST credentials stored as Airflow connections.

Each Airflow user keeps their Slurm JWT in a connection named ``slurm_jwt_<airflow_username>``
(see :func:`slurm_conn_id_for`):

    conn_type: slurm (or http)
    host:      https://codon-slurm-restd.ebi.ac.uk
    login:     Slurm account that owns the token (jobs run as this account)
    password:  the JWT
    extra:     {"api_version": "0.0.42"}   (optional)

Operators use ``slurm_conn_id`` when a DAG or task YAML sets it, otherwise
:data:`DEFAULT_SLURM_CONN_ID`. When the connection does not exist, they fall back to the
SLURM_USER / SLURM_JWT_<USER> / SLURM_JWT environment variables, as before.
"""

import base64
import binascii
import json
import logging
import re
import time
from dataclasses import dataclass
from typing import Any, Dict, Optional

from airflow.exceptions import AirflowException
from airflow.sdk.bases.hook import BaseHook
from airflow.sdk.exceptions import AirflowNotFoundException

SLURM_CONN_PREFIX = "slurm_jwt_"
DEFAULT_SLURM_USER = "ens2020"
DEFAULT_SLURM_CONN_ID = f"{SLURM_CONN_PREFIX}{DEFAULT_SLURM_USER}"
TOKEN_EXPIRY_WARNING_DAYS = 14


def env_fallback_slurm_users() -> set:
    """Slurm users that may still use the SLURM_JWT* environment variables when they have no connection.

    `[ensemblslurm] env_fallback_slurm_users` (comma-separated), default ens2020, the admin/service account.
    Every other Slurm user must have a connection.
    """
    from airflow.configuration import conf

    raw = conf.get("ensemblslurm", "env_fallback_slurm_users", fallback=DEFAULT_SLURM_USER)
    return {user.strip() for user in raw.split(",") if user.strip()}

log = logging.getLogger(__name__)


def slurm_conn_id_for(username: str) -> str:
    """Connection id holding `username`'s Slurm JWT, e.g. "vinay.k@ebi.ac.uk" -> "slurm_jwt_vinay_k_ebi_ac_uk"."""
    return SLURM_CONN_PREFIX + re.sub(r"[^a-z0-9_]", "_", username.lower())


@dataclass(frozen=True)
class SlurmConnectionSettings:
    """What a Slurm connection provides. Fields left empty in the connection are None."""

    conn_id: str
    url: Optional[str]
    user: Optional[str]
    token: Optional[str]
    api_version: Optional[str]

    def __repr__(self) -> str:  # never print the token
        return (
            f"SlurmConnectionSettings(conn_id={self.conn_id!r}, url={self.url!r}, user={self.user!r}, "
            f"api_version={self.api_version!r}, token={'***' if self.token else None})"
        )


def settings_from_connection(conn: Any) -> SlurmConnectionSettings:
    """Read a `slurm` or `http` connection. A host without a scheme gets the connection's schema, or https."""
    host = (conn.host or "").strip().rstrip("/")
    if host and "://" not in host:
        host = f"{conn.schema or 'https'}://{host}"
        if conn.port:
            host = f"{host}:{conn.port}"
    extra = conn.extra_dejson or {}
    return SlurmConnectionSettings(
        conn_id=conn.conn_id,
        url=host or None,
        user=conn.login or None,
        token=conn.password or None,
        api_version=extra.get("api_version") or None,
    )


def get_slurm_connection(conn_id: str) -> Optional[SlurmConnectionSettings]:
    """The connection's settings, or None if it does not exist. Other lookup errors are raised."""
    try:
        conn = BaseHook.get_connection(conn_id)
    except AirflowNotFoundException:
        return None
    return settings_from_connection(conn)


async def aget_slurm_connection(conn_id: str) -> Optional[SlurmConnectionSettings]:
    """Async version of get_slurm_connection, for the triggerer's event loop."""
    try:
        conn = await BaseHook.aget_connection(conn_id)
    except AirflowNotFoundException:
        return None
    return settings_from_connection(conn)


def jwt_claims(token: Optional[str]) -> Dict[str, Any]:
    """The payload of a JWT, decoded but NOT verified (only slurmrestd can verify it). {} if it is not a JWT."""
    parts = (token or "").split(".")
    if len(parts) != 3:
        return {}
    payload = parts[1] + "=" * (-len(parts[1]) % 4)
    try:
        claims = json.loads(base64.urlsafe_b64decode(payload))
    except (ValueError, binascii.Error):
        return {}
    return claims if isinstance(claims, dict) else {}


def check_slurm_token(token: Optional[str], user: Optional[str], source: str, strict: bool = True,
                      now: Optional[float] = None) -> None:
    """Check a Slurm JWT against the user it is meant for, from its `sun` (owner) and `exp` (expiry) claims.

    slurmrestd runs a job as the token's owner, whatever user name the request carries, so a token for the
    wrong account silently runs jobs as someone else. With strict=True (a connection), a wrong owner or an
    expired token raises; otherwise (the environment fallback, kept as it was) both only log a warning.
    A token within TOKEN_EXPIRY_WARNING_DAYS of expiry always logs a warning. The token is never logged.
    """
    claims = jwt_claims(token)
    if not claims:
        log.warning(f"Slurm token from {source} is not a JWT; cannot check its owner or expiry")
        return

    def problem(message: str) -> None:
        if strict:
            raise AirflowException(message)
        log.warning(message)

    owner = claims.get("sun")
    if owner and user and owner != user:
        problem(
            f"Slurm token from {source} belongs to '{owner}', not '{user}'. slurmrestd runs jobs as the token's "
            f"owner, so this job would run as '{owner}'. Use a token issued for '{user}'."
        )

    expires = claims.get("exp")
    if isinstance(expires, (int, float)):
        remaining = expires - (time.time() if now is None else now)
        expiry = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(expires))
        if remaining <= 0:
            problem(f"Slurm token from {source} expired at {expiry}. Replace it with a new token.")
        elif remaining < TOKEN_EXPIRY_WARNING_DAYS * 86400:
            log.warning(f"Slurm token from {source} expires at {expiry} ({remaining / 86400:.1f} days). Replace it soon.")


class SlurmHook(BaseHook):
    """
    Registers the `slurm` connection type, so the UI shows the right fields for a Slurm JWT connection.
    The operators read the connection through get_slurm_connection; the hook itself holds no state.
    """

    conn_name_attr = "slurm_conn_id"
    default_conn_name = DEFAULT_SLURM_CONN_ID
    conn_type = "slurm"
    hook_name = "Ensembl Slurm REST"

    def __init__(self, slurm_conn_id: str = DEFAULT_SLURM_CONN_ID, **kwargs):
        super().__init__(**kwargs)
        self.slurm_conn_id = slurm_conn_id

    def get_settings(self) -> SlurmConnectionSettings:
        return settings_from_connection(self.get_connection(self.slurm_conn_id))

    @classmethod
    def get_ui_field_behaviour(cls) -> Dict[str, Any]:
        return {
            "hidden_fields": ["schema", "port"],
            "relabeling": {"host": "Slurmrestd URL", "login": "Slurm user", "password": "Slurm JWT"},
            "placeholders": {
                "host": "https://codon-slurm-restd.ebi.ac.uk",
                "login": "Slurm account that owns the token, e.g. ens2020",
                "password": "JWT from `scontrol token`",
                "extra": '{"api_version": "0.0.42"}',
            },
        }
