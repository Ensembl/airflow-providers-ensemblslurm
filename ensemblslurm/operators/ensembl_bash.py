import logging
import os
import re
import textwrap
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Protocol, Sequence
from airflow.exceptions import AirflowException
from airflow.models.taskinstance import TaskInstance
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Context, Variable
from airflow.sdk.bases.hook import BaseHook
from airflow.utils.session import provide_session
from airflow.utils.state import State
from ensemblslurm.clients import EnsemblSlurmRestClient
from ensemblslurm.clients.ensembl_slurmdb_api.ensembl_slurm_client import SlurmJobStatus
from ensemblslurm.clients.es_client import fetch_latest_event_record
from ensemblslurm.hooks.ensembl_slack import EnsemblSlackNotifier
from ensemblslurm.hooks.slurm import (
    DEFAULT_SLURM_USER,
    SlurmConnectionSettings,
    check_slurm_token,
    env_fallback_slurm_users,
    get_slurm_connection,
    slurm_conn_id_for,
)
from ensemblslurm.triggers.slurm_job import TERMINAL_STATES, SlurmJobTrigger
from ensemblslurm.utils.log_store import (
    LogStoreConfig,
    ObjectStore,
    artifact_key,
    artifact_prefix,
    build_curl_upload_script,
    expected_artifacts,
    slurm_log_filenames,
)
from ensemblslurm.utils.slurm_child_jobs import cancel_child_jobs

NFS_LOG_COPY_DIR = "/nfs/public/rw/ens_automation/k8s_logs/"  # HPC path of the shared NFS export
NFS_LOG_READ_DIR = "/opt/airflow/codon/ens_automation/k8s_logs/"  # same export, as mounted in k8s


def as_bool(value: Any) -> bool:
    """
    Interpret a flag from an Airflow Variable or dag_run conf.

    Variables are always strings, so a plain truthiness check treats "False" / "0" as enabled.
    Only true / 1 / yes / on (any case, surrounding spaces ignored) count as True.
    """
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"true", "1", "yes", "on"}


def format_kv_table(title: str, rows: List[tuple], width: int = 88) -> str:
    """
    Render a title + aligned "key : value" rows as a boxed, monospace-friendly
    table for readable task log output.

    Args:
        title: Table heading, printed inside the top border
        rows: Sequence of (label, value) pairs. A row of (None, text) is
            rendered as a free-form line (no "key :" alignment) - handy for
            a trailing multi-line block such as a bash command.
        width: Total line width for the border rules

    Returns:
        Multi-line formatted table string, ready to pass to logging
    """
    border = "=" * width
    key_width = max((len(str(k)) for k, _ in rows if k), default=0)

    lines = [border, f" {title}", border]
    for key, value in rows:
        if key is None:
            lines.append(str(value))
        else:
            lines.append(f" {str(key).ljust(key_width)} : {value}")
    lines.append(border)

    return "\n".join(lines)


# Head-job endings caused by the cluster rather than the pipeline. A resubmit (Nextflow -resume
# skips finished tasks) can succeed; FAILED / OUT_OF_MEMORY / CANCELLED would just repeat.
RESTARTABLE_STATES = frozenset({"TIMEOUT", "NODE_FAIL", "PREEMPTED"})

# Base states of a job that is still queued or running. A task re-attaches only to such a job; any other
# job with its name (COMPLETED, FAILED, OUT_OF_MEMORY, NODE_FAIL, PREEMPTED... still shown by the
# controller for a few minutes after it ends) is finished, so the task submits a new one. A requeued job
# is back to PENDING, so it counts as active.
ACTIVE_JOB_STATES = frozenset({"PENDING", "RUNNING", "SUSPENDED"})


def _job_base_state(job) -> Optional[str]:
    """Base state of a /slurm/<ver>/jobs entry: job_state is a list (base state, then flags) or a string."""
    state = getattr(job, "job_state", None)
    if isinstance(state, (list, tuple)):
        return state[0] if state else None
    return state


def _job_submit_time(job) -> int:
    """Submit time of a /slurm/<ver>/jobs entry, 0 when unknown (v0.0.40+ wraps numbers as {set, number})."""
    submit = getattr(job, "submit_time", None)
    submit = getattr(submit, "number", submit)
    try:
        return int(submit or 0)
    except (TypeError, ValueError):
        return 0

# Set in the job environment of an automatic restart (1, 2, ...); unset on the first submission.
# The resubmitted script is the same text, and Nextflow refuses a -name it has already used in that
# launch directory ("Run name ... has been already used"), so run names add a suffix from this.
RESTART_ENV_VAR = "ENSEMBLSLURM_RESTART"


def nextflow_run_name(name: str) -> str:
    """Quoted shell word for `-name`: `name` on the first submission, `name-r<N>` on restart N."""
    return f'"{name}${{{RESTART_ENV_VAR}:+-r${RESTART_ENV_VAR}}}"'


class JobStatus(str, Enum):
    """SLURM job status enumeration."""

    FAILED = "FAILED"
    COMPLETED = "COMPLETED"
    CANCELLED = "CANCELLED"
    TIMEOUT = "TIMEOUT"
    SKIPPED = "SKIPPED"
    OUT_OF_MEMORY = "OUT_OF_MEMORY"


@dataclass
class SlurmConfig:
    """Configuration for SLURM connection and job parameters."""

    url: str = "https://codon-slurm-restd.ebi.ac.uk"
    api_version: str = "0.0.42"
    user: str = "ens2020"
    token: Optional[str] = field(default=None, repr=False)  # keep the JWT out of logs and tracebacks
    cwd: Optional[str] = None
    time_limit: int = 1440  # minutes
    memory_mb: int = 2048
    partition: Optional[str] = None
    log_directory: str = "airflow_logs"
    env: Dict[str, str] = field(default_factory=dict)


@dataclass
class NotificationConfig:
    """Configuration for notification services."""

    slack_conn_id: str = "airflow-slack-notification"
    web_log_uri: str = "https://services.airflow.ensembl-production.ebi.ac.uk/nextflow_weblog/receive"
    nf_script_path: Optional[str] = None
    required_log_conn_id: List[str] = field(default_factory=lambda: ["airflow_log", "es_log"])
    log_conn_id: List[str] = field(default_factory=lambda: ["airflow_log", "es_log"])


@dataclass
class JobInfo:
    """Information about a submitted job."""

    job_id: int
    job_name: str
    bash_command: str
    status: Optional[str] = None


class IJobSubmitter(Protocol):
    """Interface for job submission services."""

    def submit_job(self, command: str, job_name: str) -> str:
        """Submit a job and return job ID."""
        ...

    def get_job_status(self, job_id: str) -> str:
        """Get current status of a job."""
        ...

    def wait_for_job(self, job_id: str, period: int) -> str:
        """Wait for job completion and return final status."""
        ...


class INotifier(Protocol):
    """Interface for notification services."""

    def send_notification(self, message: str, context: Context, status: str = "failure") -> None:
        """Send a notification."""
        ...

    def prepare_notification_message(self, context: Context, job_info: JobInfo) -> str:
        """Prepare notification message from context and job info."""
        ...


class ICommandBuilder(Protocol):
    """Interface for command building services."""

    def build_command(self, base_command: str, job_name: str, context: Context) -> str:
        """Build the final command to execute."""
        ...


class ConfigurationParser:
    """Parses and validates configuration values."""

    @staticmethod
    def parse_memory(mem_str: str) -> int:
        """
        Convert human-readable memory string (e.g. "2GB", "512MB") to megabytes.

        Args:
            mem_str: Memory string with unit (KB, MB, GB, TB)

        Returns:
            Memory in megabytes
        """
        units = {"KB": 1 / 1024, "MB": 1, "GB": 1024, "TB": 1024 * 1024}
        mem_str = mem_str.upper().strip()
        received_unit = mem_str[-2:]

        if received_unit in units:
            for unit in units:
                if mem_str.endswith(unit):
                    try:
                        value = int(float(mem_str[:-2]) * units[unit])
                        # Zero is allowed; negative is invalid
                        if value < 0:
                            return 2048
                        return value
                    except Exception:
                        return 2048

        # Default: 2GB
        return 2048

    @staticmethod
    def parse_time(time_str: str = "1D") -> int:
        """
        Convert human-readable time string (e.g. "1D", "2H", "500M") to minutes.

        Args:
            time_str: Time string with unit (D, H, M)

        Returns:
            Time in minutes
        """
        time_str = time_str.upper().strip()

        # Validate format
        if (
            len(time_str) < 2
            or not time_str[:-1].replace(".", "", 1).isdigit()
            or time_str[-1] not in ["D", "H", "M"]
        ):
            time_str = "1D"

        number = float(time_str[:-1])
        unit = time_str[-1]

        time_units = {"D": 1440, "H": 60, "M": 1}
        minutes = number * time_units[unit]

        # Apply max limit: 7 days
        max_minutes = 7 * 1440
        if minutes > max_minutes:
            minutes = 1440  # Default to 1 day

        return int(minutes)

    @staticmethod
    def parse_job_name(context: Context, custom_name: str = "") -> str:
        """
        Generate a valid job name from context or custom name.

        Args:
            context: Airflow context
            custom_name: Optional custom job name

        Returns:
            Valid job name

        Raises:
            AirflowException: If the job name is invalid
        """
        if custom_name:
            return custom_name

        task_instance = context["ti"]
        dag_run = context["dag_run"]

        # Build job name from components
        task_id = task_instance.task_id.rsplit(".", 1)[-1]  # remove task group name from task id

        # Remove time-related special characters from run_id (ISO 8601 format)
        run_id = re.sub(r"[-:.+]", "", dag_run.run_id)

        job_name = f"{dag_run.dag_id}_{task_id}_{run_id}".lower()

        # Note: the 80-character limit is a Hive/eHive pipeline_name constraint,
        # not a general SLURM job name constraint - it's enforced in
        # HiveCommandPreparer.prepare() instead, so it only applies to
        # HiveNextflowOperator.

        # Validate job name format: must start with lowercase letter and only contain valid chars
        if not re.match("^[a-z][a-z0-9_-]*$", job_name):
            raise AirflowException(
                f"Job name {job_name} is not valid. "
                f"Must start with lowercase letter, contain only lowercase letters, digits, hyphens, "
                f"and underscores."
            )

        return job_name


class SlurmConfigBuilder:
    """Builds SlurmConfig from parameters and environment."""

    def __init__(self, parser: ConfigurationParser):
        self.parser = parser

    @staticmethod
    def user_jwt_env_var(user: str) -> str:
        """Name of the env var holding `user`'s SLURM JWT, e.g. "ensops" -> "SLURM_JWT_ENSOPS"."""
        return "SLURM_JWT_" + re.sub(r"[^A-Za-z0-9]", "_", user).upper()

    def build(
        self,
        slurm_uri: Optional[str] = None,
        slurm_api_version: Optional[str] = None,
        slurm_user: Optional[str] = None,
        slurm_jwt: Optional[str] = None,
        cwd: Optional[str] = None,
        partition: Optional[str] = None,
        time_limit: str = "7D",
        memory_per_node: str = "2GB",
        log_directory: str = "airflow_logs",
        require_token: bool = True,
    ) -> SlurmConfig:
        """
        Build SlurmConfig from parameters with environment fallbacks.

        Args:
            slurm_uri: SLURM REST API URL
            slurm_api_version: SLURM API version
            slurm_user: SLURM username
            slurm_jwt: JWT token
            cwd: Working directory
            partition: SLURM partition
            time_limit: Job time limit
            memory_per_node: Memory per node
            log_directory: Log directory path
            require_token: False skips the token check. Operators build with False when the DAG is
                parsed and resolve the real token when the task runs (see EnsemblBashOperator).

        Returns:
            Configured SlurmConfig instance

        Raises:
            AirflowException: If required parameters are missing
        """
        uri = slurm_uri or os.getenv("SLURM_URI", "https://codon-slurm-restd.ebi.ac.uk")
        api_version = slurm_api_version or os.getenv("SLURM_API_VERSION", "0.0.42")
        user = slurm_user or os.getenv("SLURM_USER", DEFAULT_SLURM_USER)
        # slurmrestd runs jobs as the token's owner, so the token must match `user`:
        # prefer the per-user SLURM_JWT_<USER> (e.g. SLURM_JWT_ENSOPS), then the shared SLURM_JWT.
        token = slurm_jwt or os.getenv(self.user_jwt_env_var(user)) or os.getenv("SLURM_JWT")

        if not all([uri, api_version, user, token if require_token else True]):
            raise AirflowException("Missing required SLURM configuration parameters")

        cwd_val = cwd or f"/hps/nobackup/flicek/ensembl/production/ensprod/ensembl_airflow/{user}/"
        time_limit_minutes = self.parser.parse_time(time_limit)
        memory_mb = self.parser.parse_memory(memory_per_node)

        env = {
            "HOME": f"/homes/{user}",
            "MODENV_ROOT": f"/homes/{user}/lib/ensembl-mod-env",
            "MODULEPATH_ROOT": f"/homes/{user}/modules",
            "PATH": "/bin/:/usr/bin/:/sbin/",
            "NXF_WORK": cwd_val,
            "NXF_PLUGINS_DIR": f"/homes/{user}/.nextflow/plugins/",
        }

        return SlurmConfig(
            url=uri,
            api_version=api_version,
            user=user,
            token=token,
            cwd=cwd_val,
            time_limit=time_limit_minutes,
            memory_mb=memory_mb,
            log_directory=log_directory,
            partition=partition,
            env=env,
        )


class NotificationConfigBuilder:
    """Builds NotificationConfig from parameters and environment."""

    @staticmethod
    def build(
        slack_conn_id: str = "airflow-slack-notification",
        web_log_uri: Optional[str] = None,
        nf_hive_script_path: Optional[str] = None,
        required_log_conn_id: Optional[List[str]] = None,
        log_conn_id: Optional[List[str]] = None,
    ) -> NotificationConfig:
        """
        Build NotificationConfig from parameters with environment fallbacks.

        Args:
            slack_conn_id: Slack connection ID
            web_log_uri: Web log URI
            nf_hive_script_path: Nextflow script path
            required_log_conn_id: Required log connection IDs
            log_conn_id: Log connection IDs

        Returns:
            Configured NotificationConfig instance
        """
        web_uri = web_log_uri or os.getenv(
            "NEXTFLOW_WEB_LOG_URI",
            "https://services.airflow.ensembl-production.ebi.ac.uk/nextflow_weblog/receive",
        )
        nf_path = nf_hive_script_path or os.getenv(
            "NF_HIVE_SCRIPT_PATH",
            f"/homes/{os.getenv('SLURM_USER', 'ens2020')}/dispatcher/main.nf",
        )

        return NotificationConfig(
            slack_conn_id=slack_conn_id,
            web_log_uri=web_uri,
            nf_script_path=nf_path,
            required_log_conn_id=required_log_conn_id or ["airflow_log", "es_log"],
            log_conn_id=log_conn_id or ["airflow_log", "es_log"],
        )


class SlurmJobService:
    """Service for SLURM job submission and monitoring."""

    def __init__(self, client: EnsemblSlurmRestClient, check_interval: int = 120):
        """
        Initialize SLURM job service.

        Args:
            client: SLURM REST API client
            check_interval: Interval in seconds to check job status
        """
        self.client = client
        self.check_interval = check_interval
        self.logger = logging.getLogger(self.__class__.__name__)

    def submit_job(self, command: str, job_name: str) -> int:
        """
        Submit a job to SLURM.

        Args:
            command: Bash command to execute
            job_name: Name of the job

        Returns:
            Job ID

        Raises:
            AirflowException: If submission fails
        """
        try:
            self.logger.info(f"Submitting job '{job_name}' to SLURM")
            self.client._parameters["name"] = job_name
            job_id = self.client.submit_script(command)
            self.logger.info(f"Successfully submitted job '{job_name}' with ID: {job_id}")
            return job_id
        except Exception as e:
            self.logger.error(f"Failed to submit job '{job_name}': {str(e)}")
            raise AirflowException(f"SLURM job submission failed: {str(e)}")

    def get_job_status(self, job_id: str) -> str:
        """
        Get current status of a job.

        Args:
            job_id: Job ID

        Returns:
            Job status string
        """
        try:
            status = self.client.get_status(job_id)
            self.logger.debug(f"Job {job_id} status: {status}")
            return status
        except Exception as e:
            self.logger.error(f"Failed to get status for job {job_id}: {str(e)}")
            raise AirflowException(f"Failed to get job status: {str(e)}")

    def wait_for_job(self, job_id: int, period: int = 30) -> str:
        """
        Wait for job completion.

        Args:
            job_id: Job ID
            period: Polling period in seconds

        Returns:
            Final job status
        """
        try:
            self.logger.info(f"Waiting for job {job_id} to complete (polling every {period}s)")
            self.client.wait_finished(job_id, period=period)
            status = self.client.get_status(job_id)
            self.logger.info(f"Job {job_id} completed with status: {status}")
            return status
        except Exception as e:
            self.logger.error(f"Error while waiting for job {job_id}: {str(e)}")
            raise AirflowException(f"Job wait failed: {str(e)}")

    def get_job_properties(self, job_id: str) -> Any:
        """
        Get detailed job properties from SLURM database.

        Args:
            job_id: Job ID

        Returns:
            Job properties object
        """
        try:
            response = self.client.get_job_properties_from_slurmdb(job_id)
            if response is None:
                raise AirflowException(f"Job {job_id} not found in SLURM DB")
            return response
        except Exception as e:
            self.logger.error(f"Failed to get properties for job {job_id}: {str(e)}")
            raise

    def get_job_status_from_slurmdb(self, job_id: int, **retry_kwargs) -> SlurmJobStatus:
        """
        Get detailed job properties from SLURM database.

        Args:
            job_id: Job ID
            retry_kwargs: Optional max_retries / retry_delay passed to the client

        Returns:
            Job properties object
        """
        try:
            response = self.client.get_job_status_from_slurmdb(job_id, **retry_kwargs)
            if response is None:
                raise AirflowException(f"Job {job_id} not found in SLURM DB")
            return response
        except Exception as e:
            self.logger.error(f"Failed to get properties for job {job_id}: {str(e)}")
            raise

    def cancel_child_jobs(self, job_name: str) -> list:
        """
        Cancel the still-active SLURM jobs submitted on behalf of head job `job_name`
        (hive workers, inner Nextflow tasks). Never raises: cleanup must not mask the
        task's real failure, and the orphan sweeper retries anything missed here.
        """
        try:
            cancelled = cancel_child_jobs(self.client, job_name)
            if cancelled:
                self.logger.warning(
                    f"Cancelled {len(cancelled)} child job(s) of '{job_name}': "
                    f"{[job.job_id for job in cancelled]}"
                )
            return cancelled
        except Exception as e:
            self.logger.error(f"Failed to clean up child jobs of '{job_name}': {e}")
            return []

    def get_job_status_and_id_by_name(self, job_name: str) -> Optional[tuple[int, str]] | None:
        """
        The still-active job named `job_name` (to re-attach to instead of submitting a duplicate).

        Looks at the controller's job list (/slurm/<ver>/jobs, this user's jobs). Only jobs that are
        PENDING, RUNNING or SUSPENDED count; finished jobs the controller still lists are ignored. If
        several active jobs share the name, the most recently submitted one is used. The state comes
        from the same listing, so there is no per-id lookup (job ids wrap round and can be ambiguous).

        Args:
            job_name: Job name

        Returns:
            (job_id, state) of the active job, or None if there is none
        """
        try:
            jobs = self.client.get_all_job_properties(all_users=False) or []
            same_name = [job for job in jobs if getattr(job, "name", None) == job_name]
            active = [job for job in same_name if _job_base_state(job) in ACTIVE_JOB_STATES]
            finished = [job for job in same_name if job not in active]
            if finished:
                self.logger.info(
                    f"Ignoring finished job(s) named '{job_name}': "
                    f"{[(job.job_id, _job_base_state(job)) for job in finished]}"
                )
            if not active:
                self.logger.info(f"No active job found with name: {job_name}")
                return None
            if len(active) > 1:
                self.logger.warning(
                    f"{len(active)} active jobs named '{job_name}': "
                    f"{[(job.job_id, _job_base_state(job)) for job in active]}; re-attaching to the newest"
                )
            job = max(active, key=_job_submit_time)
            return int(job.job_id), _job_base_state(job)
        except Exception as e:
            self.logger.error(f"Failed to get job status by name {job_name}: {str(e)}")
            raise AirflowException(f"Failed to get job status by name: {str(e)}")


class NextflowCommandBuilder:
    """Builds Nextflow commands for execution."""

    @staticmethod
    def build_command(
        base_command: str,
        job_name: str,
        context: Context,
        work_dir: str,
        web_log_uri: str,
        nf_script_path: str,
        nf_plugin_version: str = "ens-nf-weblog@2.10.2",
    ) -> str:
        """
        Build a Nextflow command wrapper around base command.

        Args:
            base_command: Base bash command to wrap
            job_name: Job name
            context: Airflow context
            work_dir: Working directory
            web_log_uri: Web log URI
            nf_script_path: Path to Nextflow script
            nf_plugin_version: Nextflow plugin version

        Returns:
            Complete Nextflow command string
        """
        task_try_number = context["ti"].try_number
        bash_cmd_file = os.path.join(work_dir, f".{job_name}.sh")
        name = f"{job_name}_{task_try_number}"

        # Indent command
        indented_command = "\n".join("\t\t" + line for line in base_command.rstrip().splitlines())
        # Todo: Nextflow Notification system :
        """
        -plugins "{nf_plugin_version}" \\
        -with-weblog "{web_log_uri}" \\
        """
        job_script = f"""

    mkdir -p "{work_dir}"
    export NXF_WORK="{work_dir}"

    # Write the bash command file
    cat > "{bash_cmd_file}" <<'EOCMD'

        {indented_command}

EOCMD

    cd "{work_dir}"
    module load production/mvp114 rel_env
    nextflow run "{nf_script_path}" \\
      --run_mode bash \\
      --cmd "bash {bash_cmd_file}" \\
      -work-dir "{work_dir}" \\
      -name {nextflow_run_name(name.lower())} \\
      -resume
    """
        return job_script


class SlackNotificationService:
    """Service for sending Slack notifications."""

    def __init__(self, slack_conn_id: str, slurm_config: SlurmConfig):
        """
        Initialize notification service.

        Args:
            slack_conn_id: Slack connection ID
            slurm_config: SLURM configuration for log paths
        """
        self.slack_conn_id = slack_conn_id
        self.slurm_config = slurm_config
        self.logger = logging.getLogger(self.__class__.__name__)

    def send_notification(self, message: str, context: Context, status: str = "failure") -> None:
        """
        Send a Slack notification.

        Args:
            message: Message to send
            context: Airflow context
            status: Status type (success/failure)
        """
        try:
            slack_notifier = EnsemblSlackNotifier(conn_id=self.slack_conn_id, context=context)
            env = Variable.get("environment", default="dev")
            block_msg = slack_notifier.format_message(context=context, error_msg=message, status=status)
            slack_notifier.post_message(message=f"{env} Ensembl Pipeline Status", block=block_msg)
            self.logger.info("Slack notification sent successfully")
        except Exception as e:
            self.logger.error(f"Failed to send Slack notification: {str(e)}")
            # Don't raise - notification failure shouldn't break pipeline

    def prepare_notification_message(self, context: Context, job_info: JobInfo) -> str:
        """
        Prepare notification message from job information.

        Args:
            context: Airflow context
            job_info: Job information

        Returns:
            Formatted message string
        """
        try:
            dag_run = context["dag_run"]
            dag_run_conf = dag_run.conf
            species_list = dag_run_conf.get("species", [])
            genome_uuids_list = dag_run_conf.get("genome_uuid", [])
            env = Variable.get("environment", default="dev")
            base_url = Variable.get("base_url", default="http://localhost:8080/")
            log_url = f"{base_url}dags/{context['ti'].dag_id}/grid?dag_run_id={context['ti'].run_id}&task_id={context['ti'].task_id}&tab=logs"

            # Check if skipped
            if context["ti"].task_id in dag_run_conf.get("skip_pipeline", []):
                return f"""
                ({env}) ✅ Pipeline/Job {self.slurm_config.user}_{job_info.job_name} Skipped
                `SpeciesList: {",".join(species_list)}`
                `GenomeUuids: {",".join(genome_uuids_list)}`
                Airflow Log: {log_url}
                """

            # Fetch ES record
            record = self._fetch_es_record(job_info.job_name, context["ti"].try_number)

            if not record:
                return f"""
                Error: No ES record found for job {job_info.job_name}
                Check codon airflow log: {os.path.join(self.slurm_config.cwd, self.slurm_config.log_directory)}
                """

            return self._format_message_from_record(
                record, job_info, species_list, genome_uuids_list, env, context
            )

        except Exception as e:
            self.logger.error(f"Error preparing notification message: {str(e)}")
            return f"Error preparing notification: {str(e)}"

    def _fetch_es_record(self, job_name: str, task_try_number: int) -> Optional[Dict]:
        """Fetch latest event record from Elasticsearch."""
        try:
            conn = BaseHook.get_connection("es_info")
            full_job_name = f"{job_name}_{task_try_number}"

            record = fetch_latest_event_record(
                conn.host,
                conn.port,
                conn.login,
                conn.password,
                "nextflow_logs",
                run_name=full_job_name,
                event_status=["completed"],
            )
            return record
        except Exception as e:
            self.logger.error(f"Failed to fetch ES record: {str(e)}")
            return None

    def _format_message_from_record(
        self,
        record: Dict,
        job_info: JobInfo,
        species_list: List[str],
        genome_uuids_list: List[str],
        env: str,
        context: Context,
    ) -> str:
        """Format message from ES record."""
        workflow = record.get("metadata", {}).get("workflow", {})
        process_list = workflow.get("stats", {}).get("processes", [])
        es_status = workflow.get("success")

        result = "\n".join(
            f"{item['name']} | {item['hash']} | Succeeded: {item['succeeded']}" for item in process_list
        )

        hive_gui = f"http://guihive.ebi.ac.uk:8080/versions/97/?driver=mysql&username=ensro&host=mysql-ens-hive-prod-1&port=4575&dbname={self.slurm_config.user}_{job_info.job_name.lower()}"

        if es_status and job_info.status == "COMPLETED":
            return f"""
            ({env}) ✅ Pipeline {self.slurm_config.user}_{job_info.job_name} completed successfully
            {hive_gui if context['ti'].task.task_type == 'HiveNextflowOperator' else ""}
            *Nextflow Details*:
            *projectDir*: `{workflow.get("projectDir")}`
            *workDir*: `{workflow.get("workDir")}`
                ```
                {result}
                ```
            *SpeciesList*: `{",".join(species_list)}`
            *GenomeUuids*: `{",".join(genome_uuids_list)}`
            """
        else:
            return f"""
            ({env}) ❌ Task `{self.slurm_config.user}_{job_info.job_name}` `{job_info.status}`:
            `workDir: {workflow.get("workDir")}`
                ```
                {result}
                ```
            *Error Msg*: {workflow.get("errorMessage")}
            *Error Report*: {workflow.get("errorReport")}
            *SpeciesList*: `{",".join(species_list)}`
            *GenomeUuids*: `{",".join(genome_uuids_list)}`
            """


class AirflowExceptionWithSlackNotification(AirflowException):
    """Raised when task fails and sends Slack notification."""

    def __init__(self, message: str, context: Context, slack_conn_id: str, status: str = "failure") -> None:
        """
        Initialize exception and send notification.

        Args:
            message: Error message
            context: Airflow context
            slack_conn_id: Slack connection ID
            status: Status type
        """
        super().__init__(message)
        self.message = message

        try:
            logging.info(f"************************Slack Notification*******************")
            ti = context.get("task_instance")
            dag_run = context.get("dag_run")
            dag_run_conf = dag_run.conf
            slack_notification_enable = as_bool(
                dag_run_conf.get(
                    "slack_notification_enable", Variable.get("slack_notification_enable", default="false")
                )
            )
            if slack_notification_enable:
                logging.info(f"{ti}")
                # data_interval_end may not be present in test contexts; guard it
                try:
                    local_dt = context.get("data_interval_end")
                    if local_dt is not None:
                        local_dt = local_dt.astimezone()
                except Exception:
                    local_dt = None

                slack_notifier = EnsemblSlackNotifier(conn_id=slack_conn_id, context=context)
                env = Variable.get("environment", default="dev")
                block_msg = slack_notifier.format_message(context=context, error_msg=message, status=status)
                logging.info(block_msg)
                # Ensure post_message is always called if notifier is available
                try:
                    slack_notifier.post_message(message=f"{env} Ensembl Pipeline Status", block=block_msg)
                except Exception as e:
                    logging.error(f"Failed to post Slack message: {str(e)}")
            else:
                logging.info(
                    """
                To enable Slack notifications, set the global variable 'slack_notification_enable' to True.
                Alternatively, you can pass the 'slack_notification_enable' parameter in the dag_run configuration.
                """
                )
                logging.info(
                    f"""
                Task: {ti.task_id} Completed with status: {status}
                Message: {message}
                """
                )
        except Exception as e:
            logging.error(f"Failed to send Slack notification: {str(e)}")


class SlurmClientFactory:
    """Factory for creating SLURM clients - enables dependency injection."""

    @staticmethod
    def create_client(config: SlurmConfig, job_name: str) -> EnsemblSlurmRestClient:
        """
        Create a SLURM REST API client.

        Args:
            config: SLURM configuration
            job_name: Job name

        Returns:
            Configured SLURM client
        """
        return EnsemblSlurmRestClient(
            url=config.url,
            user_name=config.user,
            token=config.token,
            api_version=config.api_version,
            parameters={
                "current_working_directory": config.cwd,
                "environment": config.env,
                "partition": config.partition,
                "name": job_name,
                "time_limit": config.time_limit,
                "memory_per_node": {"set": "true", "number": config.memory_mb},
            },
            log_directory=config.log_directory,
            std_split=True,
        )


class EnsemblBashOperator(BashOperator):
    """
    SOLID-compliant Airflow operator for executing Bash commands via SLURM.

    This operator follows SOLID principles:
    - Single Responsibility: Delegates to focused service classes
    - Open/Closed: Extensible through dependency injection
    - Liskov Substitution: Properly extends BashOperator
    - Interface Segregation: Uses focused service interfaces
    - Dependency Inversion: Depends on abstractions (services)
    """

    template_fields: Sequence[str] = (
        "bash_command",
        "env",
        "cwd",
        "slurm_uri",
        "slurm_api_version",
        "slurm_user",
        "slurm_conn_id",
    )

    def __init__(
        self,
        job_name: str = "",
        slurm_conn_id: Optional[str] = None,
        slurm_uri: Optional[str] = None,
        slurm_api_version: Optional[str] = None,
        slurm_user: Optional[str] = None,
        slurm_jwt: Optional[str] = None,
        cwd: Optional[str] = None,
        env_vars: Optional[List[str]] = None,
        partition: Optional[str] = "standard",
        time_limit: str = "7D",
        memory_per_node: str = "2GB",
        # Seconds between Slurm status polls. Each poll goes through the outbound proxy,
        # and pipeline jobs run for minutes to hours, so 5 minutes is the default.
        check_interval: int = 300,
        log_directory: str = "airflow_logs",
        slack_conn_id: str = "airflow-slack-notification",
        run_defer: int = 1,
        max_restarts: int = 2,
        required_log_conn_id: Optional[List[str]] = None,
        log_conn_id: Optional[List[str]] = None,
        web_log_uri: Optional[str] = None,
        nf_hive_script_path: Optional[str] = None,
        use_nextflow: bool = True,
        **kwargs,
    ):
        """Initialize operator with dependency injection.

        Slurm credentials are resolved when the task runs, not here (see _resolve_slurm_credentials):
        slurm_conn_id if the DAG or task YAML sets it, else the slurm_jwt_ens2020 connection, else the
        SLURM_USER / SLURM_JWT_<USER> / SLURM_JWT environment variables. The config built below uses the
        environment and does not require a token, so a DAG imports without one.
        """
        super().__init__(**kwargs)

        self.slurm_conn_id = slurm_conn_id
        # Which Slurm settings the DAG gave explicitly; only those override a connection's values.
        self._explicit_slurm = {
            "slurm_uri": slurm_uri is not None,
            "slurm_api_version": slurm_api_version is not None,
            "slurm_user": slurm_user is not None,
            "slurm_jwt": slurm_jwt is not None,
            "cwd": cwd is not None,
        }
        self._slurm_job_settings = {
            "partition": partition,
            "time_limit": time_limit,
            "memory_per_node": memory_per_node,
            "log_directory": log_directory,
        }
        self.slurm_conn_id_used: Optional[str] = None  # set when the task runs

        # Store use_nextflow flag
        self.use_nextflow = use_nextflow

        # Initialize services (Dependency Inversion)
        self.parser = ConfigurationParser()
        self.slurm_config_builder = SlurmConfigBuilder(self.parser)
        self.notification_config_builder = NotificationConfigBuilder()

        # Build configurations
        self.slurm_config = self.slurm_config_builder.build(
            slurm_uri,
            slurm_api_version,
            slurm_user,
            slurm_jwt,
            cwd,
            partition,
            time_limit,
            memory_per_node,
            log_directory,
            require_token=False,
        )
        self.notification_config = self.notification_config_builder.build(
            slack_conn_id, web_log_uri, nf_hive_script_path, required_log_conn_id, log_conn_id
        )

        # Expose for Airflow templating
        self.slurm_uri = self.slurm_config.url
        self.slurm_api_version = self.slurm_config.api_version
        self.slurm_user = self.slurm_config.user
        self.slurm_jwt = self.slurm_config.token
        self.cwd = self.slurm_config.cwd
        self.log_directory = self.slurm_config.log_directory
        self.partition = partition

        # Job parameters
        self.job_name = job_name
        self.env_vars = env_vars or []
        self.check_interval = check_interval
        self.run_defer = run_defer
        self.max_restarts = max_restarts

        # Runtime state
        self.job_info: Optional[JobInfo] = None
        self.ensembl_cmd: Optional[str] = None

        # Initialize services
        slurm_client = SlurmClientFactory().create_client(self.slurm_config, self.job_name)
        self.job_service = SlurmJobService(slurm_client, check_interval)
        self.notification_service = SlackNotificationService(slack_conn_id, self.slurm_config)
        self.command_builder = NextflowCommandBuilder()

        logging.info(
            f"[EnsemblBashOperator] Initialized for user '{self.slurm_config.user}' "
            f"with API version {self.slurm_config.api_version} at {self.slurm_config.url}"
        )

    def _lookup_slurm_connection(self) -> Optional[SlurmConnectionSettings]:
        """The Slurm connection to use for this run, or None to use the SLURM_JWT* environment variables.

        - slurm_conn_id set in the DAG / YAML: that connection, which must exist. Its login must match an
          explicit slurm_user.
        - not set: slurm_jwt_<slurm user>, where the Slurm user is an explicit slurm_user, else SLURM_USER,
          else ens2020. Only the admin/service accounts in env_fallback_slurm_users() (default ens2020) may
          fall back to the environment when that connection does not exist; any other user's task fails,
          so it can never run with another account's deployed token.
        """
        explicit_user = self.slurm_user if self._explicit_slurm["slurm_user"] else None

        if self.slurm_conn_id:
            settings = get_slurm_connection(self.slurm_conn_id)
            if settings is None:
                raise AirflowException(
                    f"Slurm connection '{self.slurm_conn_id}' (slurm_conn_id) does not exist. Create it (Admin > "
                    "Connections: Slurm user as Login, JWT as Password), or remove slurm_conn_id to use the "
                    "default credentials."
                )
            if explicit_user and settings.user and explicit_user != settings.user:
                raise AirflowException(
                    f"slurm_user '{explicit_user}' does not match the login '{settings.user}' of Slurm "
                    f"connection '{self.slurm_conn_id}'. Jobs run as the token's owner; remove slurm_user "
                    "or use that user's connection."
                )
        else:
            slurm_user = explicit_user or os.getenv("SLURM_USER") or DEFAULT_SLURM_USER
            conn_id = slurm_conn_id_for(slurm_user)
            fallback_users = env_fallback_slurm_users()
            may_use_environment = slurm_user in fallback_users
            try:
                settings = get_slurm_connection(conn_id)
            except Exception as e:
                if not may_use_environment:
                    raise AirflowException(f"Could not read Slurm connection '{conn_id}': {e}") from e
                logging.warning(f"Could not read Slurm connection '{conn_id}' ({e}); using the environment")
                return None
            if settings is None:
                if may_use_environment:
                    return None  # admin/service account: SLURM_JWT_<USER> / SLURM_JWT, as before connections
                raise AirflowException(
                    f"No Slurm connection for Slurm user '{slurm_user}': create '{conn_id}' (Admin > Connections: "
                    f"'{slurm_user}' as Login, its JWT as Password), or set slurm_conn_id to your connection. Only "
                    f"{', '.join(sorted(fallback_users))} may use the SLURM_JWT* environment variables."
                )
            if settings.user != slurm_user:
                raise AirflowException(
                    f"Slurm connection '{conn_id}' has login '{settings.user}', but this task runs as "
                    f"'{slurm_user}'. Set its login to '{slurm_user}', or set slurm_conn_id."
                )

        if not settings.user or not settings.token:
            raise AirflowException(
                f"Slurm connection '{settings.conn_id}' needs Login (the Slurm user) and Password (the JWT)"
            )
        return settings

    def _resolve_slurm_credentials(self) -> None:
        """Choose the Slurm account and JWT for this run and rebuild the Slurm client if they changed.

        Runs in the worker every time the task starts or resumes, so connections are never read when the
        DAG is parsed and the token never goes into the DAG or the trigger table.
        """

        def explicit(name: str) -> Optional[str]:
            # The rendered value when the DAG set it; None lets the connection or environment decide.
            return getattr(self, name) if self._explicit_slurm[name] else None

        settings = None if self._explicit_slurm["slurm_jwt"] else self._lookup_slurm_connection()

        if settings:
            config = self.slurm_config_builder.build(
                slurm_uri=explicit("slurm_uri") or settings.url,
                slurm_api_version=explicit("slurm_api_version") or settings.api_version,
                slurm_user=settings.user,
                slurm_jwt=settings.token,
                cwd=explicit("cwd"),
                **self._slurm_job_settings,
            )
            source = f"connection '{settings.conn_id}'"
            check_slurm_token(config.token, config.user, source, strict=True)
        else:
            # Pre-connection behaviour; raises if no token is found.
            config = self.slurm_config_builder.build(
                slurm_uri=explicit("slurm_uri"),
                slurm_api_version=explicit("slurm_api_version"),
                slurm_user=explicit("slurm_user"),
                slurm_jwt=explicit("slurm_jwt"),
                cwd=explicit("cwd"),
                **self._slurm_job_settings,
            )
            source = "the slurm_jwt argument" if self._explicit_slurm["slurm_jwt"] else (
                f"environment ({self.slurm_config_builder.user_jwt_env_var(config.user)} or SLURM_JWT)"
            )
            # Warnings only: the environment fallback keeps its old behaviour (e.g. SLURM_JWT used for any user).
            check_slurm_token(config.token, config.user, source, strict=False)

        self.slurm_conn_id_used = settings.conn_id if settings else None
        logging.info(f"Slurm user '{config.user}' at {config.url}, token from {source}")

        if config == self.slurm_config:
            return
        self.slurm_config = config
        self.slurm_uri = config.url
        self.slurm_api_version = config.api_version
        self.slurm_user = config.user
        self.slurm_jwt = config.token
        self.cwd = config.cwd
        self.job_service = SlurmJobService(
            SlurmClientFactory().create_client(config, self.job_name), self.check_interval
        )
        self.notification_service = SlackNotificationService(self.notification_config.slack_conn_id, config)

    def _prepare_slurm_job(self, context: Context) -> None:
        """
        Prepare the SLURM job runtime configuration.
        Resolves the Slurm credentials, then updates environment, run_defer, and job_name.
        """
        self._resolve_slurm_credentials()

        # Dynamically update SLURM client environment with user env and env_vars
        current_env = self.slurm_config.env.copy()
        if hasattr(self, "env") and self.env:
            current_env.update(self.env)

        if self.env_vars:
            if isinstance(self.env_vars, dict):
                current_env.update(self.env_vars)
            elif isinstance(self.env_vars, list):
                for item in self.env_vars:
                    if "=" in item:
                        k, v = item.split("=", 1)
                        current_env[k] = v

        self.job_service.client._parameters["environment"] = current_env

        dag_run = context["dag_run"]
        dag_run_conf = dag_run.conf or {}

        # Update run_defer from config
        self.run_defer = dag_run_conf.get("run_defer", self.run_defer)

        # Parse job name
        self.job_name = self.parser.parse_job_name(context, self.job_name)

    def pre_execute(self, context: Context) -> None:
        """Prepare command before execution."""
        try:
            logging.info("Preparing command for execution")

            self._prepare_slurm_job(context)

            # Build command - skip Nextflow wrapping if use_nextflow is False
            if self.use_nextflow:
                work_dir = os.path.join(self.slurm_config.cwd, self.job_name)
                nf_plugin_version = Variable.get("nf_plugin", default="ens-nf-weblog@2.10.2")

                self.ensembl_cmd = self.command_builder.build_command(
                    base_command=self.bash_command,
                    job_name=self.job_name,
                    context=context,
                    work_dir=work_dir,
                    web_log_uri=self.notification_config.web_log_uri,
                    nf_script_path=self.notification_config.nf_script_path,
                    nf_plugin_version=nf_plugin_version,
                )
                logging.info(f"Prepared Nextflow-wrapped job '{self.job_name}' for execution")
            else:
                # Direct execution without Nextflow wrapper (used by decorator tasks)
                self.ensembl_cmd = self.bash_command
                logging.info(f"Prepared direct job '{self.job_name}' for execution (no Nextflow)")

        except Exception as e:
            logging.error(f"Error in pre_execute: {str(e)}")
            raise AirflowExceptionWithSlackNotification(
                f"Error during pre_execute: {str(e)}", context, self.notification_config.slack_conn_id
            )

    def execute(self, context: Context) -> Any:
        """Execute the job."""
        try:
            logging.info(f"Executing job '{self.job_name}'")

            task_instance = context["ti"]
            dag_run = context["dag_run"]
            dag_run_conf = dag_run.conf

            # Check for skip
            task_name = task_instance.task_id.rsplit(".", 1)[-1]
            if task_name in dag_run_conf.get("skip_pipeline", []):
                logging.info(f"Skipping task {task_instance.task_id}")
                task_instance.state = State.SKIPPED
                self.job_info  = JobInfo(
                    job_id=1, job_name=self.job_name, bash_command=self.ensembl_cmd, status="SKIPPED"
                )
                return

            # Re-attach to a job with this name that is still queued or running (e.g. the task's worker died
            # while the job kept going); otherwise submit a new one.
            logging.info(f"Checking for active SLURM jobs with name '{self.job_name}'")
            existing_job = self.job_service.get_job_status_and_id_by_name(self.job_name)
            if existing_job is not None:
                self.job_info = JobInfo(
                    job_id=existing_job[0],
                    job_name=self.job_name,
                    bash_command=self.ensembl_cmd,
                    status=existing_job[1],
                )
                logging.warning(
                    f"Re-attaching to active SLURM job {existing_job[0]} ({existing_job[1]}) named "
                    f"'{self.job_name}' instead of submitting a new job"
                )

            else:
                logging.info(f"Submitting a new SLURM job for '{self.job_name}'")
                job_id = self.job_service.submit_job(self.ensembl_cmd, self.job_name)
                self.job_info = JobInfo(job_id=job_id, job_name=self.job_name, bash_command=self.ensembl_cmd)

            # Push Jobs status to XCom for downstream tasks
            task_instance.xcom_push(
                key="job_info",
                value={
                    "job_id": self.job_info.job_id,
                    "task_id": task_instance.task_id,
                    "job_name": self.job_name,
                    "user": self.slurm_config.user,
                },
            )

            # Monitor job
            if self.run_defer:
                self._defer_monitoring(context, self.job_info.job_id)
            else:
                status = self.job_service.wait_for_job(self.job_info.job_id, period=self.check_interval)
                self.job_info.status = status

                if status != "COMPLETED":
                    logging.error(f"**Task: {self.job_name} Failed for slurm job_id  {job_id} **")
                    self.job_service.cancel_child_jobs(self.job_name)
                    # raise ValueError(f"Job {self.job_name} failed with status {status}")

        except Exception as e:
            logging.error(f"Error in execute: {str(e)}")
            raise AirflowExceptionWithSlackNotification(
                f"Failed to execute job: {str(e)}", context, self.notification_config.slack_conn_id
            )

    def _defer_until_job_finishes(self, job_id: int, job_name: str, bash_command: str, restarts: int = 0) -> None:
        """Defer once; SlurmJobTrigger polls SLURM in the triggerer and resumes the task when the job ends."""
        self.defer(
            trigger=SlurmJobTrigger(
                job_id=job_id,
                job_name=job_name,
                poll_interval=self.check_interval,
                slurm_uri=self.slurm_config.url,
                slurm_api_version=self.slurm_config.api_version,
                slurm_user=self.slurm_config.user,
                # The connection id only (None = environment); the triggerer reads the token itself.
                slurm_conn_id=getattr(self, "slurm_conn_id_used", None),
            ),
            method_name="_monitor_job",
            kwargs={"job_id": job_id, "job_name": job_name, "bash_command": bash_command, "restarts": restarts},
        )

    def _restart_job(self, context: Context, job_name: str, bash_command: str, restarts: int) -> None:
        """Resubmit the head job (Nextflow -resume skips finished work) and defer on the new job.

        The script is resubmitted unchanged; RESTART_ENV_VAR in the job environment gives the Nextflow
        run a new -name. pre_execute rebuilds the environment whenever the task resumes, so the value
        set here applies to this submission only.
        """
        parameters = self.job_service.client._parameters
        environment = dict(parameters.get("environment") or {})
        environment[RESTART_ENV_VAR] = str(restarts)
        parameters["environment"] = environment

        job_id = self.job_service.submit_job(bash_command, job_name)
        self.job_info = JobInfo(job_id=job_id, job_name=job_name, bash_command=bash_command)
        logging.warning(f"Restarted '{job_name}' as SLURM job {job_id} (restart {restarts}/{self.max_restarts})")

        context["ti"].xcom_push(
            key="job_info",
            value={
                "job_id": job_id,
                "task_id": context["ti"].task_id,
                "job_name": job_name,
                "user": self.slurm_config.user,
            },
        )
        self._defer_until_job_finishes(job_id, job_name, bash_command, restarts)

    def _defer_monitoring(self, context: Context, job_id: int) -> None:
        """Defer job monitoring.

        No status call here: SlurmJobTrigger polls straight away, so a check before deferring
        was one extra request through the proxy per task and one more place to fail.
        """
        logging.info(f"Deferring monitoring for job {job_id} to SlurmJobTrigger")

        self._defer_until_job_finishes(job_id, self.job_name, self.ensembl_cmd)

    def _monitor_job(
        self,
        context: Context,
        event: Optional[Dict[str, Any]] = None,
        job_id: int = None,
        job_name: str = None,
        bash_command: str = None,
        restarts: int = 0,
    ) -> Any:
        """Monitor deferred job."""
        try:
            if isinstance(event, dict) and event.get("status") == "ERROR":
                raise AirflowException(
                    f"Lost track of SLURM job {job_id}: {event.get('message')}"
                )

            if not (isinstance(event, dict) and event.get("status") in TERMINAL_STATES):
                # Resumed by a legacy TimeDeltaTrigger (task deferred before this version was
                # deployed): hand over to SlurmJobTrigger without polling here. The trigger checks
                # at once and tolerates transient Slurm/proxy errors; a direct call here failed
                # the whole task on a single proxy timeout.
                logging.info(f"Job {job_id}: no terminal event, handing monitoring to SlurmJobTrigger")
                self._defer_until_job_finishes(job_id, job_name, bash_command, restarts)
                return  # defer() raises TaskDeferred; kept explicit for readability

            status = event["status"]
            self.job_info = JobInfo(
                job_id=job_id, job_name=job_name, bash_command=bash_command, status=status
            )

            logging.info(f"Job {job_id} reached terminal state: {status}")

            if status != "COMPLETED":
                logging.error(f"**Task: {job_name} Failed for slurm job_id  {job_id} with slurm status {status}**")
                # The head job is gone (cancelled, timed out, OOM, node failure...) but hive
                # workers / inner Nextflow jobs it submitted keep running unless cancelled here.
                # Must happen before any restart, so old children never overlap the new head.
                self.job_service.cancel_child_jobs(job_name)

                if status in RESTARTABLE_STATES and restarts < self.max_restarts:
                    self._restart_job(context, job_name, bash_command, restarts + 1)

        except Exception as e:
            raise AirflowExceptionWithSlackNotification(
                str(e), context, self.notification_config.slack_conn_id
            )

    def post_execute(self, context: Any, result: Any = None) -> None:
        """Post-execution operations."""

        log_store = self._resolve_log_store(context)
        try_number = context["ti"].try_number
        rows = [
            ("Task", self.task_id),
            ("Job Name", self.job_info.job_name),
            ("Job ID", self.job_info.job_id),
            ("Status", self.job_info.status),
            ("Log Directory", f"{self.cwd}/{self.log_directory}/{self.job_name}"),
            ("CWD", f"{self.cwd}/{self.job_name}/"),
        ]
        if log_store and log_store.is_object_store:
            prefix = artifact_prefix(log_store.prefix, self.job_info.job_name, try_number)
            rows.append(("Log Store", f"s3://{log_store.bucket}/{prefix}/"))
        rows += [(None, " Command:"), (None, textwrap.indent(self.bash_command.strip(), "   "))]
        msg = format_kv_table("POST EXECUTION SUMMARY", rows)

        try:
            if self.job_info.status == "SKIPPED":
                logging.info(f"Task {self.task_id} was skipped, no logs to fetch")
                logging.info(msg)
                return

            if log_store is not None:
                self._collect_job_logs(log_store, try_number)

            if self.job_info.status != "COMPLETED":
                logging.error(msg)
                raise ValueError(f"{msg}")
            logging.info(msg)
        except Exception as e:
            logging.info(msg)
            raise AirflowExceptionWithSlackNotification(
                str(e), context, self.notification_config.slack_conn_id
            )

    def _resolve_log_store(self, context: Any) -> Optional[LogStoreConfig]:
        """Log store for this run; None (logs skipped, task not failed) if the settings are invalid."""
        try:
            dag_run = context.get("dag_run")
            return LogStoreConfig.from_airflow((dag_run.conf if dag_run else None) or {})
        except Exception as e:
            logging.error(f"Invalid Slurm log store settings, Slurm logs will not be fetched: {e}")
            return None

    def _collect_job_logs(self, log_store: LogStoreConfig, try_number: int) -> None:
        """
        Upload the head job's artifacts and print its Slurm .out/.err into the task log.
        Log retrieval problems are logged, never raised: they must not fail (or mask) the job's own result.
        """
        try:
            logging.info("Fetching Logs from slurm .......")
            copy_job_status = self.upload_job_artifacts(log_store, try_number)
            if copy_job_status != "COMPLETED":
                logging.error(f"Log Files copy job failed with status: {copy_job_status}")
                return

            logging.info(f"Logs copied successfully for job {self.job_info.job_name}")
            logging.info("************************Slurm Logs****************************************")
            if log_store.is_object_store:
                self._log_object_store_files(log_store, try_number)
            else:
                self._log_nfs_files()
        except Exception as e:
            logging.error(f"Could not fetch Slurm logs for job {self.job_info.job_name}: {e}")

    def _log_nfs_files(self) -> None:
        for name in slurm_log_filenames(self.job_info.job_name, self.job_info.job_id):
            slurm_log_file = os.path.join(NFS_LOG_READ_DIR, name)
            if os.path.exists(slurm_log_file):
                with open(slurm_log_file, "r") as f:
                    for line in f:
                        logging.info(line.strip())
            else:
                logging.warning(f"Log file {slurm_log_file} not found in k8s log directory")

    def _log_object_store_files(self, log_store: LogStoreConfig, try_number: int) -> None:
        store = ObjectStore(log_store.conn_id, log_store.bucket)
        for name in slurm_log_filenames(self.job_info.job_name, self.job_info.job_id):
            key = artifact_key(log_store.prefix, self.job_info.job_name, try_number, name)
            result = store.read_tail(key)
            if result is None:
                logging.warning(f"Log file {store.uri(key)} not found in the log store")
                continue
            text, truncated = result
            if truncated:
                logging.info(f"(showing the end of {store.uri(key)}; the full file is in the log store)")
            for line in text.splitlines():
                logging.info(line.strip())

    def upload_job_artifacts(self, log_store: Optional[LogStoreConfig] = None, try_number: int = 1) -> str:
        """
        Copy the head job's Slurm logs and Nextflow reports where Airflow can read them, using a small job on
        the datamover partition (it also works after TIMEOUT/OOM, when the head job itself could not).

        - nfs: cp to the shared NFS export (legacy).
        - objectscale: curl to pre-signed PUT URLs, so HPC needs no object-store credentials.

        Returns:
            Final status of the copy job
        """
        log_store = log_store or LogStoreConfig()
        job_name = self.job_info.job_name
        copy_job_name = f"{job_name}_copy_logs"
        slurm_copy_client = SlurmClientFactory.create_client(self.slurm_config, copy_job_name)
        slurm_copy_client._parameters["partition"] = "datamover"
        job_service = SlurmJobService(slurm_copy_client, 90)

        if log_store.is_object_store:
            store = ObjectStore(log_store.conn_id, log_store.bucket)
            uploads = [
                (path, store.presigned_put(artifact_key(log_store.prefix, job_name, try_number, name), log_store.url_expiry))
                for path, name in expected_artifacts(
                    self.cwd, self.log_directory, job_name, self.job_info.job_id, try_number
                )
            ]
            copy_command = build_curl_upload_script(uploads)
            destination = store.uri(artifact_prefix(log_store.prefix, job_name, try_number) + "/")
        else:
            copy_sources = [
                f"{self.cwd}/{self.log_directory}/{job_name}.{self.job_info.job_id}.*",
                f"{self.cwd}/{job_name}/{job_name}_*_report.html",
                f"{self.cwd}/{job_name}_*_report.html",
            ]
            copy_command = f"shopt -s nullglob; cp -r {' '.join(copy_sources)}  {NFS_LOG_COPY_DIR} "
            destination = NFS_LOG_COPY_DIR

        copy_job_id = job_service.submit_job(copy_command, copy_job_name)
        logging.info(f"Copying logs for job {job_name} from {self.cwd}/{self.log_directory}/ to {destination}")
        return self.job_service.wait_for_job(copy_job_id, period=5)

    def copy_k8s_logs(self):
        """Deprecated alias of upload_job_artifacts() for the legacy shared-NFS copy."""
        return self.upload_job_artifacts()

    def on_kill(self) -> None:
        """Handle task kill."""
        logging.warning("Task killed")
        # Note: Sending notification with empty context may fail
        # Better to handle this through Airflow's built-in notification mechanisms
