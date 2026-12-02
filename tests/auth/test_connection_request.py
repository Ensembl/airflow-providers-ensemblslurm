"""ConnectionPostMiddleware labels connection-API POSTs and replays the body unchanged."""

import json

import pytest
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route
from starlette.testclient import TestClient

from ensemblslurm.auth.connection_request import (
    CREATE,
    DEFAULTS,
    OTHER,
    ConnectionPostMiddleware,
    EnsemblSlurmAuthPlugin,
    current_connection_post,
)


async def _echo(request: Request):
    post = current_connection_post()
    body = await request.body()
    return JSONResponse({
        "kind": post.kind if post else None,
        "connection_id": post.connection_id if post else None,
        "body": body.decode(),
    })


@pytest.fixture
def client():
    app = Starlette(routes=[
        Route("/api/v2/connections", _echo, methods=["POST", "GET"]),
        Route("/api/v2/connections/{action}", _echo, methods=["POST", "PATCH"]),
        Route("/api/v2/variables", _echo, methods=["POST"]),
    ])
    app.add_middleware(ConnectionPostMiddleware)
    return TestClient(app)


def test_create_exposes_connection_id_and_replays_body(client):
    body = json.dumps({"connection_id": "slurm_jwt_compara", "conn_type": "slurm", "password": "jwt"})

    result = client.post("/api/v2/connections", content=body).json()

    assert result["kind"] == CREATE
    assert result["connection_id"] == "slurm_jwt_compara"
    assert result["body"] == body  # the endpoint still gets the full body


@pytest.mark.parametrize("body", ["not json", "[]", json.dumps({"connection_id": 5}), ""])
def test_create_with_unreadable_id(client, body):
    result = client.post("/api/v2/connections", content=body).json()

    assert (result["kind"], result["connection_id"]) == (CREATE, None)


def test_defaults_and_test_are_labelled(client):
    assert client.post("/api/v2/connections/defaults").json()["kind"] == DEFAULTS
    assert client.post("/api/v2/connections/test", content="{}").json()["kind"] == OTHER


@pytest.mark.parametrize("method, path", [
    ("GET", "/api/v2/connections"),
    ("PATCH", "/api/v2/connections/slurm_jwt_compara"),
    ("POST", "/api/v2/variables"),
])
def test_other_requests_untouched(client, method, path):
    assert client.request(method, path, content="{}").json()["kind"] is None


def test_label_does_not_leak_between_requests(client):
    client.post("/api/v2/connections", content=json.dumps({"connection_id": "a"}))

    assert current_connection_post() is None


def test_plugin_registers_middleware():
    (entry,) = EnsemblSlurmAuthPlugin.fastapi_root_middlewares
    assert entry["middleware"] is ConnectionPostMiddleware
