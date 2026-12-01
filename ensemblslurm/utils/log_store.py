"""
Slurm job artifacts (Slurm .out/.err, Nextflow reports) in an S3-compatible object store (Dell ObjectScale).

Jobs run on HPC, but the operator runs on an Airflow worker and only talks to HPC through slurmrestd. After
the head job ends, the operator signs one short-lived pre-signed PUT URL per expected file and submits a small
datamover job that uploads them with curl. HPC therefore needs no object-store credentials or tooling; only
Airflow holds a key (Airflow connection `slurm_log_conn_id`), which it also uses to read the files back.

Object layout (single definition, shared by the operator and the slurm_runs plugin):

    s3://<bucket>/<prefix>/<job_name>/try_<n>/<filename>

The store is selected by the `slurm_log_store` setting ("nfs" keeps the legacy shared-NFS copy, "objectscale"
uses the bucket), read from the dag_run conf first and then from Airflow Variables.
"""

import os
import shlex
from dataclasses import dataclass
from typing import Any, List, Mapping, Optional, Sequence, Tuple

STORE_NFS = "nfs"
STORE_OBJECTSCALE = "objectscale"
STORES = (STORE_NFS, STORE_OBJECTSCALE)

DEFAULT_CONN_ID = "objectscale_default"
DEFAULT_URL_EXPIRY = 3600  # seconds; covers the datamover job queueing before it uploads
DEFAULT_MAX_TAIL_BYTES = 5 * 1024 * 1024


@dataclass(frozen=True)
class LogStoreConfig:
    """Where Slurm job artifacts go: the legacy shared NFS, or an object-store bucket."""

    store: str = STORE_NFS
    bucket: str = ""
    prefix: str = ""
    conn_id: str = DEFAULT_CONN_ID
    url_expiry: int = DEFAULT_URL_EXPIRY

    @property
    def is_object_store(self) -> bool:
        return self.store == STORE_OBJECTSCALE

    @classmethod
    def from_airflow(cls, dag_run_conf: Optional[Mapping[str, Any]] = None) -> "LogStoreConfig":
        """
        Build the config from the dag_run conf, falling back to Airflow Variables:
        slurm_log_store, slurm_log_bucket, slurm_log_prefix, slurm_log_conn_id, slurm_log_url_expiry.

        Raises:
            ValueError: unknown store, or "objectscale" without a bucket
        """
        from airflow.sdk import Variable

        conf = dag_run_conf or {}

        def setting(name: str, default: Any) -> Any:
            return conf[name] if name in conf else Variable.get(name, default=default)

        store = str(setting("slurm_log_store", STORE_NFS)).strip().lower()
        if store not in STORES:
            raise ValueError(f"slurm_log_store must be one of {STORES}, got {store!r}")

        config = cls(
            store=store,
            bucket=str(setting("slurm_log_bucket", "")).strip(),
            prefix=str(setting("slurm_log_prefix", "")).strip().strip("/"),
            conn_id=str(setting("slurm_log_conn_id", DEFAULT_CONN_ID)).strip(),
            url_expiry=int(setting("slurm_log_url_expiry", DEFAULT_URL_EXPIRY)),
        )
        if config.is_object_store and not config.bucket:
            raise ValueError("slurm_log_bucket must be set when slurm_log_store is 'objectscale'")
        return config


def artifact_prefix(prefix: str, job_name: str, try_number: int) -> str:
    """Object-key prefix holding every artifact of one task try."""
    return "/".join(part for part in (prefix.strip("/"), job_name, f"try_{try_number}") if part)


def artifact_key(prefix: str, job_name: str, try_number: int, filename: str) -> str:
    """Object key of one artifact."""
    return f"{artifact_prefix(prefix, job_name, try_number)}/{filename}"


def slurm_log_filenames(job_name: str, job_id: Any) -> List[str]:
    """Slurm stdout/stderr names as written by EnsemblSlurmRestClient (std_split=True)."""
    return [f"{job_name}.{job_id}.out", f"{job_name}.{job_id}.err"]


def nextflow_report_filename(job_name: str, try_number: int) -> str:
    """Nextflow HTML report name (run name "<job_name>_<try>", see NextflowCommandBuilder)."""
    return f"{job_name}_{try_number}_report.html"


def expected_artifacts(
    cwd: str, log_directory: str, job_name: str, job_id: Any, try_number: int
) -> List[Tuple[str, str]]:
    """
    (local HPC path, object filename) for every artifact a head job may leave behind.

    Pre-signed URLs need exact names, so there are no globs here. The Nextflow report may be in the job's
    work dir or in cwd; both paths map to the same object and the upload script sends whichever exists.
    """
    base = cwd.rstrip("/")
    log_dir = log_directory if os.path.isabs(log_directory) else f"{base}/{log_directory}"
    report = nextflow_report_filename(job_name, try_number)
    artifacts = [(f"{log_dir}/{name}", name) for name in slurm_log_filenames(job_name, job_id)]
    artifacts += [(f"{base}/{job_name}/{report}", report), (f"{base}/{report}", report)]
    return artifacts


def build_curl_upload_script(uploads: Sequence[Tuple[str, str]]) -> str:
    """
    Bash script for the datamover job: PUT each existing file to its pre-signed URL.

    Missing files are skipped (not every job writes a report); a failed upload makes the job exit non-zero.
    """
    lines = [
        "rc=0",
        'upload() { if [ -f "$1" ]; then curl -sS --fail --retry 3 --upload-file "$1" "$2" || rc=1; '
        'else echo "skipping missing $1"; fi; }',
    ]
    lines += [f"upload {shlex.quote(path)} {shlex.quote(url)}" for path, url in uploads]
    lines.append("exit $rc")
    return "\n".join(lines) + "\n"


class ObjectStore:
    """Thin wrapper over the Amazon provider's S3Hook, pointed at ObjectScale through an Airflow connection."""

    def __init__(self, conn_id: str, bucket: str, hook: Any = None):
        self.conn_id = conn_id
        self.bucket = bucket
        self._hook = hook

    @property
    def hook(self) -> Any:
        if self._hook is None:
            try:
                from airflow.providers.amazon.aws.hooks.s3 import S3Hook
            except ImportError as e:
                raise ImportError(
                    "slurm_log_store 'objectscale' needs apache-airflow-providers-amazon "
                    "(pip install airflow-providers-ensemblslurm[objectstore])"
                ) from e
            self._hook = S3Hook(aws_conn_id=self.conn_id)
        return self._hook

    def uri(self, key: str = "") -> str:
        return f"s3://{self.bucket}/{key}"

    def presigned_put(self, key: str, expires: int = DEFAULT_URL_EXPIRY) -> str:
        return self.hook.generate_presigned_url(
            "put_object", params={"Bucket": self.bucket, "Key": key}, expires_in=expires
        )

    def exists(self, key: str) -> bool:
        return bool(self.hook.check_for_key(key, bucket_name=self.bucket))

    def read_text(self, key: str) -> Optional[str]:
        """Whole object as text, or None if it does not exist."""
        data = self._get(key)
        return None if data is None else _decode(data)

    def read_tail(self, key: str, max_bytes: int = DEFAULT_MAX_TAIL_BYTES) -> Optional[Tuple[str, bool]]:
        """
        Last `max_bytes` of an object as (text, truncated), or None if it does not exist.
        A ranged GET keeps a huge Slurm log from being pulled into the worker in full.
        """
        size = self._size(key)
        if size is None:
            return None
        truncated = size > max_bytes
        data = self._get(key, f"bytes={size - max_bytes}-" if truncated else None)
        return ("" if data is None else _decode(data)), truncated

    def _size(self, key: str) -> Optional[int]:
        try:
            return int(self.hook.get_conn().head_object(Bucket=self.bucket, Key=key)["ContentLength"])
        except Exception as e:
            if _is_not_found(e):
                return None
            raise

    def _get(self, key: str, byte_range: Optional[str] = None) -> Optional[bytes]:
        kwargs = {"Bucket": self.bucket, "Key": key}
        if byte_range:
            kwargs["Range"] = byte_range
        try:
            return self.hook.get_conn().get_object(**kwargs)["Body"].read()
        except Exception as e:
            if _is_not_found(e):
                return None
            raise


def _decode(data: bytes) -> str:
    return data.decode("utf-8", errors="replace")


def _is_not_found(error: Exception) -> bool:
    """botocore ClientError for a missing key, without importing botocore at module load."""
    code = str(getattr(error, "response", {}).get("Error", {}).get("Code", ""))
    return code in ("404", "NoSuchKey", "NotFound")
