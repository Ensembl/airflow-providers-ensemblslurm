import subprocess
from unittest import mock

import pytest

from ensemblslurm.utils.log_store import (
    DEFAULT_CONN_ID,
    DEFAULT_URL_EXPIRY,
    STORE_NFS,
    STORE_OBJECTSCALE,
    LogStoreConfig,
    ObjectStore,
    artifact_key,
    artifact_prefix,
    build_curl_upload_script,
    expected_artifacts,
)


def _variables(values):
    return lambda key, default=None: values.get(key, default)


class _NotFound(Exception):
    response = {"Error": {"Code": "404"}}


class _FakeS3Client:
    """head_object/get_object over an in-memory dict, mimicking boto3's not-found and Range behaviour."""

    def __init__(self, objects):
        self.objects = objects
        self.get_calls = []

    def head_object(self, Bucket, Key):
        if Key not in self.objects:
            raise _NotFound()
        return {"ContentLength": len(self.objects[Key])}

    def get_object(self, Bucket, Key, Range=None):
        self.get_calls.append(Range)
        if Key not in self.objects:
            raise _NotFound()
        data = self.objects[Key]
        if Range:
            data = data[int(Range[len("bytes="):-1]):]
        return {"Body": mock.Mock(read=mock.Mock(return_value=data))}


def _store(objects):
    client = _FakeS3Client(objects)
    hook = mock.Mock(get_conn=mock.Mock(return_value=client))
    return ObjectStore("conn", "bucket", hook=hook), hook, client


class TestLogStoreConfig:
    @mock.patch("airflow.sdk.Variable.get", side_effect=_variables({}))
    def test_defaults_to_nfs(self, _):
        config = LogStoreConfig.from_airflow({})
        assert config == LogStoreConfig(store=STORE_NFS, conn_id=DEFAULT_CONN_ID, url_expiry=DEFAULT_URL_EXPIRY)
        assert not config.is_object_store

    @mock.patch("airflow.sdk.Variable.get", side_effect=_variables({
        "slurm_log_store": " ObjectScale ", "slurm_log_bucket": "logs", "slurm_log_prefix": "/slurm/",
        "slurm_log_conn_id": "s3_dev", "slurm_log_url_expiry": "600",
    }))
    def test_reads_variables_and_normalises(self, _):
        config = LogStoreConfig.from_airflow(None)
        assert config == LogStoreConfig(STORE_OBJECTSCALE, "logs", "slurm", "s3_dev", 600)
        assert config.is_object_store

    @mock.patch("airflow.sdk.Variable.get", side_effect=_variables({"slurm_log_store": "objectscale", "slurm_log_bucket": "b"}))
    def test_dag_run_conf_overrides_variables(self, _):
        assert LogStoreConfig.from_airflow({"slurm_log_store": "nfs"}).store == STORE_NFS

    @mock.patch("airflow.sdk.Variable.get", side_effect=_variables({"slurm_log_store": "s3"}))
    def test_unknown_store_raises(self, _):
        with pytest.raises(ValueError, match="slurm_log_store"):
            LogStoreConfig.from_airflow({})

    @mock.patch("airflow.sdk.Variable.get", side_effect=_variables({"slurm_log_store": "objectscale"}))
    def test_objectscale_without_bucket_raises(self, _):
        with pytest.raises(ValueError, match="slurm_log_bucket"):
            LogStoreConfig.from_airflow({})


class TestLayout:
    def test_artifact_key(self):
        assert artifact_key("slurm", "mvp_x_38_1", 2, "a.out") == "slurm/mvp_x_38_1/try_2/a.out"

    def test_empty_prefix_has_no_leading_slash(self):
        assert artifact_prefix("", "job", 1) == "job/try_1"
        assert artifact_key("/", "job", 1, "f") == "job/try_1/f"

    def test_expected_artifacts(self):
        assert expected_artifacts("/hps/ens2020/", "airflow_logs", "job", 77, 3) == [
            ("/hps/ens2020/airflow_logs/job.77.out", "job.77.out"),
            ("/hps/ens2020/airflow_logs/job.77.err", "job.77.err"),
            ("/hps/ens2020/job/job_3_report.html", "job_3_report.html"),
            ("/hps/ens2020/job_3_report.html", "job_3_report.html"),
        ]

    def test_expected_artifacts_absolute_log_directory(self):
        paths = [path for path, _ in expected_artifacts("/hps/w", "/abs/logs", "job", 1, 1)]
        assert paths[:2] == ["/abs/logs/job.1.out", "/abs/logs/job.1.err"]


class TestCurlUploadScript:
    def test_quotes_urls_and_paths(self):
        script = build_curl_upload_script([("/hps/a b.out", "https://s3/k?X-Amz-Signature=x&y=1")])
        assert "upload '/hps/a b.out' 'https://s3/k?X-Amz-Signature=x&y=1'" in script
        assert script.rstrip().endswith("exit $rc")

    def test_uploads_existing_skips_missing_and_reports_failure(self, tmp_path):
        """Run the generated script with a stub curl: existing files uploaded, missing skipped, curl failure -> exit 1."""
        (tmp_path / "bin").mkdir()
        curl = tmp_path / "bin" / "curl"
        curl.write_text('#!/bin/sh\necho "$@" >> "$CURL_LOG"\ncase "$*" in *s3/broken*) exit 22;; esac\n')
        curl.chmod(0o755)
        present = tmp_path / "job.1.out"
        present.write_text("hello")
        log = tmp_path / "curl.log"
        env = {"PATH": f"{tmp_path / 'bin'}:/usr/bin:/bin", "CURL_LOG": str(log)}

        ok = build_curl_upload_script([(str(present), "https://s3/ok"), (str(tmp_path / "missing"), "https://s3/m")])
        result = subprocess.run(["bash", "-c", ok], env=env, capture_output=True, text=True)
        assert result.returncode == 0
        assert log.read_text().splitlines() == [f"-sS --fail --retry 3 --upload-file {present} https://s3/ok"]
        assert "skipping missing" in result.stdout

        failing = build_curl_upload_script([(str(present), "https://s3/broken")])
        assert subprocess.run(["bash", "-c", failing], env=env).returncode == 1


class TestObjectStore:
    def test_presigned_put(self):
        store, hook, _ = _store({})
        hook.generate_presigned_url.return_value = "https://signed"
        assert store.presigned_put("k", 600) == "https://signed"
        hook.generate_presigned_url.assert_called_once_with(
            "put_object", params={"Bucket": "bucket", "Key": "k"}, expires_in=600
        )

    def test_read_tail_small_object_is_not_truncated(self):
        store, _, client = _store({"k": b"line1\nline2\n"})
        assert store.read_tail("k", max_bytes=100) == ("line1\nline2\n", False)
        assert client.get_calls == [None]

    def test_read_tail_large_object_uses_range(self):
        store, _, client = _store({"k": b"0123456789"})
        assert store.read_tail("k", max_bytes=4) == ("6789", True)
        assert client.get_calls == ["bytes=6-"]

    def test_missing_object_returns_none(self):
        store, _, _ = _store({})
        assert store.read_tail("nope") is None
        assert store.read_text("nope") is None

    def test_read_text_decodes_invalid_utf8(self):
        store, _, _ = _store({"k": b"ok \xff"})
        assert store.read_text("k") == "ok �"

    def test_other_errors_propagate(self):
        store, hook, _ = _store({})
        hook.get_conn.return_value.head_object = mock.Mock(side_effect=RuntimeError("denied"))
        with pytest.raises(RuntimeError, match="denied"):
            store.read_tail("k")

    def test_missing_amazon_provider_gives_clear_error(self):
        store = ObjectStore("conn", "bucket")
        with mock.patch.dict("sys.modules", {"airflow.providers.amazon.aws.hooks.s3": None}):
            with pytest.raises(ImportError, match=r"\[objectstore\]"):
                _ = store.hook
