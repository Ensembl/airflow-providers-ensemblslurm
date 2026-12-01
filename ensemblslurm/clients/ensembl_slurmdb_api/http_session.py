"""
Shared, pooled HTTP session for all Slurm REST calls made through pyslurmutils.

Why: pyslurmutils calls the bare ``requests.request(...)`` for every API call, so every
submit / status poll / cancel opened a brand-new TCP connection to the outbound proxy
(hh-wwwcache.ebi.ac.uk), a new CONNECT tunnel and a new TLS handshake. With many tasks
polling in parallel the proxy stopped accepting connections and a single
``ProxyError(ConnectTimeoutError)`` failed the Airflow task.

This module routes those calls through one ``requests.Session`` per process:

- keep-alive connection pool, so polls reuse open proxy tunnels instead of opening new ones;
- retries with backoff + jitter on connection errors (the request never reached the server,
  so this is safe even for the job-submit POST);
- read errors and 502/503/504 are retried for GET/DELETE only, never for POST, so a job
  submission is never sent twice;
- an explicit (connect, read) timeout instead of none, so a dead proxy fails in seconds.

The proxy is still used: ``trust_env`` stays True, so HTTPS_PROXY / NO_PROXY apply as before.
Only ``pyslurmutils`` is affected; Slack, Elasticsearch and other ``requests`` users are not.
"""

from __future__ import annotations

import logging
import os
import threading
import types
from typing import Any, Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from pyslurmutils.client.rest.api import slurm_access

logger = logging.getLogger(__name__)

# (connect, read) seconds. Read is generous: slurmdb job queries can be slow under load.
DEFAULT_TIMEOUT = (10, 60)
# Connections kept open per host. The triggerer polls many jobs from a thread pool.
POOL_MAXSIZE = 20

_lock = threading.Lock()
_session: Optional[requests.Session] = None
_session_pid: Optional[int] = None


def build_retry() -> Retry:
    """Retry policy for Slurm REST calls (see module docstring)."""
    return Retry(
        total=None,
        connect=5,  # proxy/server connect failures: request not sent, safe for any method
        read=2,  # dropped/timed-out responses: only for allowed_methods
        status=3,  # transient proxy/gateway errors: only for allowed_methods
        other=0,
        allowed_methods=frozenset({"GET", "DELETE"}),
        status_forcelist=(502, 503, 504),
        backoff_factor=1,  # 0s, 2s, 4s, 8s, 16s (capped by backoff_max)
        backoff_max=30,
        backoff_jitter=1.0,  # spread retries so parallel triggers don't hit the proxy together
        raise_on_status=False,  # hand the last response to pyslurmutils' own error handling
        respect_retry_after_header=True,
    )


def _build_session() -> requests.Session:
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=build_retry(), pool_connections=4, pool_maxsize=POOL_MAXSIZE)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def get_session() -> requests.Session:
    """Process-wide session; rebuilt after a fork so a child never reuses its parent's sockets."""
    global _session, _session_pid
    pid = os.getpid()
    if _session is None or _session_pid != pid:
        with _lock:
            if _session is None or _session_pid != pid:
                _session = _build_session()
                _session_pid = pid
                logger.debug("Created pooled Slurm HTTP session for pid %s", pid)
    return _session


def request(method: str, url: str, **kwargs: Any) -> requests.Response:
    """Drop-in for ``requests.request`` used by pyslurmutils."""
    if kwargs.get("timeout") is None:
        kwargs["timeout"] = DEFAULT_TIMEOUT
    return get_session().request(method, url, **kwargs)


class _RequestsShim(types.ModuleType):
    """Looks like the ``requests`` module, except ``request`` goes through the shared session."""

    def __getattr__(self, name: str) -> Any:
        return getattr(requests, name)


_shim = _RequestsShim("requests")
_shim.request = request


def install() -> None:
    """Point pyslurmutils at the shared session. Idempotent."""
    if slurm_access.requests is not _shim:
        slurm_access.requests = _shim


def uninstall() -> None:
    """Restore the plain ``requests`` module in pyslurmutils (tests / opt-out)."""
    slurm_access.requests = requests
