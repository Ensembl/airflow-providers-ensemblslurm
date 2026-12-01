"""Tests for the pooled Slurm HTTP session (ensemblslurm/clients/ensembl_slurmdb_api/http_session.py)."""

import json
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

import pytest
import requests
from pyslurmutils.client.rest.api import slurm_access
from urllib3.exceptions import ConnectTimeoutError, MaxRetryError, ProtocolError, ProxyError, ReadTimeoutError

from ensemblslurm.clients.ensembl_slurmdb_api import http_session

SLURM_HEADERS = {"X-SLURM-USER-NAME": "ensprod", "X-SLURM-USER-TOKEN": "token"}


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def fresh_session(monkeypatch):
    """Each test starts with no cached session, no proxy, and no real backoff sleeps."""
    for var in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy", "ALL_PROXY", "all_proxy"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setattr(http_session, "_session", None)
    monkeypatch.setattr(http_session, "_session_pid", None)
    monkeypatch.setattr("urllib3.util.retry.time.sleep", lambda _seconds: None)
    yield
    if http_session._session is not None:
        http_session._session.close()


class _Handler(BaseHTTPRequestHandler):
    """HTTP/1.1 keep-alive server; behaviour chosen by path, every hit recorded."""

    protocol_version = "HTTP/1.1"
    hits = []  # (method, path, client_port)

    def log_message(self, *args):
        pass

    def _handle(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)
        type(self).hits.append((self.command, self.path, self.client_address[1]))

        if self.path == "/drop":
            # Close without answering: client sees RemoteDisconnected (a read error).
            self.close_connection = True
            self.connection.shutdown(socket.SHUT_RDWR)
            return
        if self.path == "/unavailable":
            status, payload = 503, {"error": "proxy busy"}
        else:
            status, payload = 200, {"ok": True}
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = do_POST = do_DELETE = _handle


@pytest.fixture
def server():
    _Handler.hits = []
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}", _Handler.hits
    httpd.shutdown()
    httpd.server_close()


# ---------------------------------------------------------------------------
# Retry policy
# ---------------------------------------------------------------------------


class TestRetryPolicy:
    @pytest.mark.parametrize("method", ["GET", "POST", "DELETE"])
    def test_proxy_connect_timeout_is_retried_for_any_method(self, method):
        """The production failure: ProxyError(ConnectTimeoutError). The request never left the pod."""
        error = ProxyError("Unable to connect to proxy", ConnectTimeoutError(None, "timed out"))
        retry = http_session.build_retry().increment(method=method, url="/slurmdb/v0.0.42/job/1", error=error)
        assert retry.connect == 4

    def test_connect_retries_are_bounded(self):
        retry = http_session.build_retry()
        for _ in range(5):
            retry = retry.increment(method="POST", url="/x", error=ConnectTimeoutError(None, "timed out"))
        with pytest.raises(MaxRetryError):
            retry.increment(method="POST", url="/x", error=ConnectTimeoutError(None, "timed out"))

    @pytest.mark.parametrize("error", [ReadTimeoutError(None, "/x", "read timed out"), ProtocolError("reset")])
    def test_read_error_on_post_is_not_retried(self, error):
        """A submit that may have reached Slurm must never be re-sent (no duplicate jobs)."""
        with pytest.raises((ReadTimeoutError, ProtocolError)):
            http_session.build_retry().increment(method="POST", url="/slurm/v0.0.42/job/submit", error=error)

    @pytest.mark.parametrize("method", ["GET", "DELETE"])
    def test_read_error_on_idempotent_method_is_retried(self, method):
        retry = http_session.build_retry().increment(
            method=method, url="/x", error=ReadTimeoutError(None, "/x", "read timed out")
        )
        assert retry.read == 1

    @pytest.mark.parametrize("status", [502, 503, 504])
    def test_gateway_status_retried_only_for_idempotent_methods(self, status):
        retry = http_session.build_retry()
        assert retry.is_retry("GET", status)
        assert retry.is_retry("DELETE", status)
        assert not retry.is_retry("POST", status)

    def test_client_errors_are_not_retried(self):
        retry = http_session.build_retry()
        for status in (400, 401, 403, 404, 500):
            assert not retry.is_retry("GET", status)

    def test_backoff_is_capped(self):
        retry = http_session.build_retry()
        for _ in range(5):
            retry = retry.increment(method="GET", url="/x", error=ConnectTimeoutError(None, "timed out"))
        assert retry.get_backoff_time() <= retry.backoff_max + retry.backoff_jitter


# ---------------------------------------------------------------------------
# Session behaviour against a real local server
# ---------------------------------------------------------------------------


class TestSessionBehaviour:
    def test_requests_reuse_one_connection(self, server):
        """Keep-alive: repeated polls share one TCP connection instead of opening a new one each time."""
        base, hits = server
        for _ in range(5):
            assert http_session.request("GET", f"{base}/ok").status_code == 200

        assert len(hits) == 5
        assert len({port for _, _, port in hits}) == 1

    def test_post_not_resent_after_dropped_response(self, server):
        base, hits = server
        with pytest.raises(requests.exceptions.ConnectionError):
            http_session.request("POST", f"{base}/drop", json={"job": {}})
        assert [m for m, _, _ in hits] == ["POST"]

    def test_get_retried_after_dropped_response(self, server):
        base, hits = server
        with pytest.raises(requests.exceptions.ConnectionError):
            http_session.request("GET", f"{base}/drop")
        assert len(hits) == 1 + 2  # first try + read=2 retries

    def test_get_retried_on_503_then_returns_last_response(self, server):
        base, hits = server
        response = http_session.request("GET", f"{base}/unavailable")
        assert response.status_code == 503  # raise_on_status=False: pyslurmutils handles the error
        assert len(hits) == 1 + 3  # first try + status=3 retries

    def test_post_not_retried_on_503(self, server):
        base, hits = server
        assert http_session.request("POST", f"{base}/unavailable", json={}).status_code == 503
        assert len(hits) == 1

    def test_connect_timeout_retried_even_for_post(self):
        """Simulates the proxy not accepting connections: 1 attempt + 5 connect retries, then fail."""
        with mock.patch(
            "urllib3.util.connection.create_connection", side_effect=socket.timeout("timed out")
        ) as create_connection:
            with pytest.raises(requests.exceptions.ConnectTimeout):
                http_session.request("POST", "http://slurm.invalid:80/slurm/v0.0.42/job/submit", json={})
        assert create_connection.call_count == 6

    def test_default_timeout_applied(self):
        with mock.patch.object(requests.Session, "request") as session_request:
            http_session.request("GET", "http://slurm.invalid/x")
        assert session_request.call_args.kwargs["timeout"] == http_session.DEFAULT_TIMEOUT

    def test_explicit_timeout_kept(self):
        with mock.patch.object(requests.Session, "request") as session_request:
            http_session.request("GET", "http://slurm.invalid/x", timeout=5)
        assert session_request.call_args.kwargs["timeout"] == 5

    def test_session_still_uses_proxy_environment(self):
        """The proxy is required (no direct route), so env proxy settings must still apply."""
        assert http_session.get_session().trust_env is True

    def test_session_cached_per_process(self):
        assert http_session.get_session() is http_session.get_session()

    def test_new_session_after_fork(self, monkeypatch):
        parent = http_session.get_session()
        monkeypatch.setattr(http_session.os, "getpid", lambda: -1)
        child = http_session.get_session()
        assert child is not parent
        assert http_session.get_session() is child

    def test_session_shared_across_threads(self):
        sessions = []
        threads = [threading.Thread(target=lambda: sessions.append(http_session.get_session())) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert len({id(s) for s in sessions}) == 1


# ---------------------------------------------------------------------------
# pyslurmutils wiring
# ---------------------------------------------------------------------------


class TestPyslurmutilsWiring:
    def test_installed_on_import(self):
        assert slurm_access.requests is http_session._shim

    def test_install_is_idempotent(self):
        http_session.install()
        http_session.install()
        assert slurm_access.requests is http_session._shim

    def test_shim_delegates_other_attributes(self):
        assert slurm_access.requests.Response is requests.Response
        assert slurm_access.requests.exceptions is requests.exceptions

    def test_global_requests_untouched(self):
        """Slack / Elasticsearch / other requests users keep the plain module."""
        assert requests.request is not http_session.request

    def test_pyslurmutils_request_goes_through_pooled_session(self, server):
        base, hits = server
        for _ in range(3):
            assert slurm_access.slurm_request("GET", base, "/ok", headers=SLURM_HEADERS) == {"ok": True}
        assert len(hits) == 3
        assert len({port for _, _, port in hits}) == 1

    def test_uninstall_restores_requests(self):
        try:
            http_session.uninstall()
            assert slurm_access.requests is requests
        finally:
            http_session.install()
