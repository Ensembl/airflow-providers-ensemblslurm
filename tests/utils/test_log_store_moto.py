"""
End-to-end check of the object-store path against moto's S3 server (no real ObjectScale needed):
real S3Hook, real pre-signed PUT URLs, the generated datamover script run with the real curl, then read back.

Skipped unless moto[server] and apache-airflow-providers-amazon are installed (the [objectstore] extra).
"""

import json
import shutil
import subprocess

import pytest

pytest.importorskip("airflow.providers.amazon.aws.hooks.s3")
moto_server = pytest.importorskip("moto.server")

from ensemblslurm.utils.log_store import (  # noqa: E402
    ObjectStore,
    artifact_key,
    build_curl_upload_script,
    expected_artifacts,
)

pytestmark = pytest.mark.skipif(shutil.which("curl") is None, reason="needs curl")

BUCKET = "slurm-logs-test"


@pytest.fixture(scope="module")
def s3_endpoint():
    server = moto_server.ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    host, port = server.get_host_and_port()
    yield f"http://{host}:{port}"
    server.stop()


@pytest.fixture
def store(s3_endpoint, monkeypatch):
    conn = {
        "conn_type": "aws",
        "login": "testing",
        "password": "testing",
        "extra": {"endpoint_url": s3_endpoint, "region_name": "us-east-1"},
    }
    monkeypatch.setenv("AIRFLOW_CONN_OBJECTSCALE_TEST", json.dumps(conn))
    store = ObjectStore("objectscale_test", BUCKET)
    client = store.hook.get_conn()
    if BUCKET not in [b["Name"] for b in client.list_buckets().get("Buckets", [])]:
        client.create_bucket(Bucket=BUCKET)
    return store


def test_presigned_curl_upload_and_read_back(store, tmp_path):
    cwd, job_name, job_id, try_number = tmp_path / "work", "mvp_test_job_38_1", 4242, 1
    (cwd / "airflow_logs").mkdir(parents=True)
    (cwd / job_name).mkdir()
    (cwd / "airflow_logs" / f"{job_name}.{job_id}.out").write_text("hello from slurm\nsecond line\n")
    (cwd / job_name / f"{job_name}_{try_number}_report.html").write_text("<html>report</html>")
    # .err and the cwd-level report are absent on purpose: they must be skipped, not fail the job

    uploads = [
        (path, store.presigned_put(artifact_key("slurm", job_name, try_number, name), 300))
        for path, name in expected_artifacts(str(cwd), "airflow_logs", job_name, job_id, try_number)
    ]
    result = subprocess.run(["bash", "-c", build_curl_upload_script(uploads)], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr

    out_key = artifact_key("slurm", job_name, try_number, f"{job_name}.{job_id}.out")
    assert store.read_tail(out_key) == ("hello from slurm\nsecond line\n", False)
    assert store.read_tail(out_key, max_bytes=12) == ("second line\n", True)
    assert store.read_text(artifact_key("slurm", job_name, try_number, f"{job_name}_1_report.html")) == "<html>report</html>"
    assert store.read_tail(artifact_key("slurm", job_name, try_number, f"{job_name}.{job_id}.err")) is None
    # (moto does not enforce pre-signed URL expiry; a failed curl -> non-zero exit is covered in test_log_store.py)
