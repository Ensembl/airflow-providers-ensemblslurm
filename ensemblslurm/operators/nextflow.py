import os
import logging
import re
from typing import Sequence, Optional
from airflow.sdk import Context, Variable
from ensemblslurm.operators.ensembl_bash import (
    EnsemblBashOperator,
    ICommandBuilder,
    AirflowExceptionWithSlackNotification,
    as_bool,
    nextflow_run_name,
)

logger = logging.getLogger(__name__)

# By default Nextflow exits 0 when failed tasks were dropped by errorStrategy 'ignore', so the Slurm job
# and the Airflow task pass. workflow.failOnIgnore (Nextflow >= 24.10) makes it exit non-zero instead;
# a task that failed and then passed on retry still counts as a success.
FAIL_ON_IGNORE_CONFIG = "workflow.failOnIgnore = true"

# An automatic restart (see EnsemblBashOperator._restart_job) reruns with the same -with-report and
# -with-trace paths. Nextflow will not replace existing files there, so without this the restarted run
# writes no report or trace and the first attempt's stale ones are kept.
OVERWRITE_REPORTS_CONFIG = "report.overwrite = true\ntrace.overwrite = true"

# `nextflow -C <file> run ...` uses only that config file and silently skips every -c file, including
# the one that sets failOnIgnore. Only -C inside a nextflow command counts (not `tar -C`, `make -C`...).
_NEXTFLOW_EXCLUSIVE_CONFIG = re.compile(r"(?:^|[\s/])nextflow[ \t][^\n;|&]*?(?<=[ \t])-C(?=\s)")


def uses_exclusive_config(command: str) -> bool:
    """True if a `nextflow` command in `command` passes -C (line continuations are joined first)."""
    return bool(_NEXTFLOW_EXCLUSIVE_CONFIG.search(command.replace("\\\n", " ")))


class DynamicNextflowCommandBuilder(ICommandBuilder):
    """
    Builds dynamic Nextflow commands using DAG run configuration.

    Args:
        fail_on_ignore: True (default) makes the run fail when any task failed and was ignored by
            errorStrategy 'ignore' (Nextflow's workflow.failOnIgnore). False keeps Nextflow's own
            behaviour: those failures are only reported in the job log.
    """

    def __init__(self, fail_on_ignore: bool = True):
        self.fail_on_ignore = as_bool(fail_on_ignore)

    def build_command(
        self,
        base_command: str,
        job_name: str,
        context: Context,
    ) -> str:
        dag_run_conf = context["dag_run"].conf or {}
        task_try_number = context["ti"].try_number

        params = context.get("params", {})
        work_dir = params.get("work_dir")
        web_log_uri = params.get("web_log_uri")

        if not work_dir or not web_log_uri:
            raise ValueError("Missing required params: work_dir or web_log_uri")

        nf_plugin_version = Variable.get(
            "nf_plugin", default="ens-nf-weblog@2.10.2"
        )

        dynamic_args = []

        for key in ["genome_uuid", "antispecies"]:
            value = dag_run_conf.get(key)
            if value:
                value_str = ",".join(value) if isinstance(value, list) else str(value)
                dynamic_args.append(f"--{key} {value_str}")

        """
        #Todo add plugin later 
        f"-plugins {nf_plugin_version}",
        f"-with-weblog '{web_log_uri}'",

        """
        # File names keep <job>_<try> on restarts too (slurm_runs and the log upload look them up by it);
        # only the Nextflow run name gets the restart suffix.
        run_name = f"{job_name}_{task_try_number}"
        run_config = f"{work_dir}/.{run_name}_airflow.config"
        dynamic_args.extend(
            [
                f"-work-dir {work_dir}",
                f"-name {nextflow_run_name(run_name)}",
                f"-with-report {work_dir}/{run_name}_report.html",
                f"-with-trace {work_dir}/{run_name}_trace.txt",
                f"-c {run_config}",
            ]
        )

        # Extra config for this run, written by the job itself so it exists on HPC. A -c file is applied
        # after the pipeline's own nextflow.config, so it takes precedence.
        config_lines = [OVERWRITE_REPORTS_CONFIG]
        if self.fail_on_ignore:
            if uses_exclusive_config(base_command):
                logger.warning(
                    "The nextflow command uses -C, so Nextflow skips the -c config that sets "
                    f"'{FAIL_ON_IGNORE_CONFIG}': failed tasks ignored by errorStrategy 'ignore' will NOT fail "
                    "this task. Add that line to the -C config file, or use -c instead of -C."
                )
            config_lines.append(FAIL_ON_IGNORE_CONFIG)
        config_text = "\n".join(config_lines)
        write_config = f"""
        cat > "{run_config}" <<'EOF_NF_AIRFLOW_CONFIG'
{config_text}
EOF_NF_AIRFLOW_CONFIG
"""

        dynamic_args.append("-resume")
        full_command = f"{base_command.strip()} {' '.join(dynamic_args)}"

        return f"""
        export NXF_WORK="{work_dir}"
        mkdir -p "{work_dir}"
        cd "{work_dir}"
        {write_config}
        {full_command}
        """


class NextflowOperator(EnsemblBashOperator):
    """
    NextflowOperator for running Nextflow workflows.
    It encapsulates the orchestration logic while delegating command building to an
    ICommandBuilder interface for extensibility. This design ensures that the operator
    remains clean and focused on orchestration, adhering to the Single Responsibility Principle (SRP).
    """

    template_fields: Sequence[str] = (
        "bash_command",
        "env",
        "cwd",
        "slurm_uri",
        "slurm_api_version",
        "slurm_user",
        "slurm_conn_id",
        "job_name",
    )

    def __init__(
        self,
        command_builder: Optional[ICommandBuilder] = None,
        fail_on_ignore: bool = True,
        **kwargs,
    ):
        """
        Initialize NextflowOperator.

        Args:
            command_builder: Optional custom command builder (for extensibility)
            fail_on_ignore: True (default) fails the task when the pipeline finishes with failed tasks
                that errorStrategy 'ignore' let through. Set False for pipelines where ignoring is
                intended. Not used when a custom command_builder is given.
        """
        super().__init__(**kwargs)

        self.command_builder: ICommandBuilder = (
            command_builder or DynamicNextflowCommandBuilder(fail_on_ignore=fail_on_ignore)
        )

    # ----------------------------------
    # Pre-execution (Orchestration only)
    # ----------------------------------
    def pre_execute(self, context: Context) -> None:
        try:
            logger.info("Preparing Nextflow execution")

            self._prepare_slurm_job(context)

            # Prepare working directory
            work_dir = os.path.join(self.cwd, self.job_name)

            # Inject runtime parameters for builder
            context["params"] = {
                "work_dir": work_dir,
                "web_log_uri": self.notification_config.web_log_uri,
            }

            # Delegate command creation (SRP ✅)
            self.ensembl_cmd = self.command_builder.build_command(
                base_command=self.bash_command,
                job_name=self.job_name,
                context=context,
            )

            logger.info(
                f"""
                Nextflow job prepared:
                - job_name: {self.job_name}
                - run_defer: {self.run_defer}
                - try_number: {context['ti'].try_number}
                - work_dir: {work_dir}
                """
            )

        except Exception as e:
            logger.error(f"Error in pre_execute: {str(e)}")

            raise AirflowExceptionWithSlackNotification(
                f"Error during pre_execute: {str(e)}",
                context,
                self.notification_config.slack_conn_id,
            )

    # ----------------------------------
    # Kill handling (optional override)
    # ----------------------------------
    def on_kill(self) -> None:
        logger.warning("Nextflow task killed")
        try:
            if hasattr(self, "subprocess_hook"):
                self.subprocess_hook.send_sigterm()
        except Exception as e:
            logger.error(f"Error during kill handling: {str(e)}")