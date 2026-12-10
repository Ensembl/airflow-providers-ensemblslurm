from pyslurmutils.client import SlurmScriptRestClient
from pyslurmutils.client import utils
from pydantic import BaseModel
from typing import Optional
import logging
import time

logger = logging.getLogger(__name__)


def _submission_time(job) -> int:
    """Submit time of a slurmdb job record (seconds since epoch), 0 when the record has none."""
    submission = getattr(getattr(job, "time", None), "submission", None)
    # slurmrestd v0.0.40+ may wrap numbers as {"set": ..., "number": ...}
    submission = getattr(submission, "number", submission)
    try:
        return int(submission or 0)
    except (TypeError, ValueError):
        return 0


def select_job_record(jobs, job_id, job_name: Optional[str] = None):
    """
    This job's record among `jobs`, as returned by /slurmdb/<ver>/job/<job_id>, or None.

    Slurm job ids wrap round (codon reached ~67M and restarted; 51.35M ids were used in June 2026 and
    again in December 2026), and accounting keeps the old jobs. The endpoint returns every job that ever
    had this id, so jobs[0] can be a months-old COMPLETED job while ours is RUNNING. A job submitted a
    few seconds ago may not be in accounting yet, and then the old job is the only record.

    With `job_name`, only a record with this id and name is ours; if there is none, return None (not
    found yet), never another job's record. Without it (callers that do not know the name), use the
    most recently submitted record with this id.
    """
    def same_id(job):
        try:
            return int(getattr(job, "job_id", None)) == int(job_id)
        except (TypeError, ValueError):
            return False

    candidates = [job for job in jobs if same_id(job)]
    if job_name:
        candidates = [job for job in candidates if getattr(job, "name", None) == job_name]
    if not candidates:
        if jobs:
            logger.info(
                f"slurmdb has no record for job {job_id}"
                + (f" named {job_name!r}" if job_name else "")
                + f", only {[(getattr(job, 'job_id', '?'), getattr(job, 'name', '?')) for job in jobs]} "
                "(job id reused by older jobs); treating it as not found yet"
            )
        return None
    chosen = max(candidates, key=_submission_time)
    if len(jobs) > 1:
        logger.info(
            f"slurmdb returned {len(jobs)} records for job id {job_id} (reused id); using the one named "
            f"{getattr(chosen, 'name', '?')!r} submitted at {_submission_time(chosen)}"
        )
    return chosen


class SlurmJobStatus(BaseModel):
    status: str
    reason: Optional[str] = None
    exit_code: Optional[int] = None


class EnsemblSlurmRestClient(SlurmScriptRestClient):
    """
    Represents a REST client interface for interacting with Slurm job properties
    and statuses via the Ensembl Slurm Database.

    This class is designed to inherit from the SlurmScriptRestClient and provides
    methods to query and manage job-specific data from the Slurm workload manager,
    primarily for purposes such as querying the database for job properties or
    to check the status of jobs based on provided job IDs.
    """

    def get_job_properties_from_slurmdb(
        self, job_id: int, raise_on_error=True, request_options: Optional[dict] = None
    ) -> Optional[BaseModel]:
        """
        Retrieves job properties from the Slurm database for a given job ID.

        Args:
            job_id (int): The ID of the job to retrieve properties for.
            raise_on_error (bool, optional): Whether to raise an exception on error. Defaults to True.
            request_options (dict, optional): Additional request options. Defaults to None.

        Returns:
            Optional[BaseModel]: The job properties if successful, otherwise None.
        """
        request_options = utils.merge_mappings(
            request_options, {"path_params": {"job_id": job_id}}
        )


        response = self.get(
            f"/slurmdb/{self._api_version_str}/job/{{job_id}}",
            request_options=request_options,
            raise_on_error=raise_on_error,
         )
        return response

    def get_job_status_from_slurmdb(
            self,
            job_id: int,
            raise_on_error: bool = True,
            request_options: Optional[dict] = None,
            max_retries: int = 3,
            retry_delay: int = 300,
            job_name: Optional[str] = None,
    ) -> Optional[SlurmJobStatus]:
        """
        Retrieves the status of a job from the Slurm database with retry logic.

        If the job status is UNKNOWN, retries up to max_retries times with a
        retry_delay (seconds) blocking sleep between each attempt. Pass
        max_retries=1 from async/trigger code to get a single non-sleeping check.

        Args:
            job_id (int): The ID of the job to retrieve status for.
            raise_on_error (bool, optional): Whether to raise an exception on error. Defaults to True.
            request_options (dict, optional): Additional request options. Defaults to None.
            max_retries (int, optional): Attempts while the status is UNKNOWN. Defaults to 3.
            retry_delay (int, optional): Seconds to sleep between attempts. Defaults to 300.

        Returns:
            Optional[SlurmJobStatus]: The job status if successful, otherwise None.
        """
        job_status = None

        for attempt in range(max_retries):
            response = self.get_job_properties_from_slurmdb(
                job_id,
                raise_on_error=raise_on_error,
                request_options=request_options,
            )

            job = select_job_record(response.jobs, job_id, job_name) if response and getattr(response, "jobs", None) else None
            if job is None:
                # Not in accounting (yet), or only older jobs that had the same id
                job_status = SlurmJobStatus(
                    status="UNKNOWN",
                    reason="JOB_NOT_FOUND",
                    exit_code=1,
                )
            else:
                state = job.state.current[0] if job.state and job.state.current else None
                reason = job.state.reason if job.state else None
                exit_code = None

                if job.exit_code and job.exit_code.return_code:
                    exit_code = job.exit_code.return_code.number

                job_status = SlurmJobStatus(
                    status=state,
                    reason=reason,
                    exit_code=exit_code,
                )

            # If status is not UNKNOWN, return immediately
            if job_status.status != "UNKNOWN":
                return job_status

            # If this is not the last attempt and status is UNKNOWN, retry after delay
            if attempt < max_retries - 1:
                print(f"Job {job_id} status is UNKNOWN. Retrying in {retry_delay}s... (Attempt {attempt + 1}/{max_retries})")
                time.sleep(retry_delay)
            else:
                # Last attempt, return the UNKNOWN status
                print(f"Job {job_id} status remains UNKNOWN after {max_retries} attempts.")

        return job_status

