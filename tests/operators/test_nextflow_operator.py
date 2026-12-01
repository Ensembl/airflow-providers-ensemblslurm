"""
Test suite for DynamicNextflowCommandBuilder and NextflowOperator.
"""

import os
import shutil
import subprocess
import pytest
from unittest.mock import Mock, patch

from ensemblslurm.operators.nextflow import (
    DynamicNextflowCommandBuilder,
    NextflowOperator,
    uses_exclusive_config,
)
from ensemblslurm.operators.ensembl_bash import AirflowExceptionWithSlackNotification, nextflow_run_name


# ============================================================================
# FIXTURES
# ============================================================================

@pytest.fixture
def mock_context():
    """Create a mock Airflow context (plain dict, mirroring runtime Context)."""
    context = {
        'ti': Mock(),
        'task_instance': Mock(),
        'dag_run': Mock(),
        'task': Mock(),
    }
    context['ti'].task_id = 'test_task'
    context['ti'].dag_id = 'test_dag'
    context['ti'].run_id = 'manual__20240101t123045'
    context['ti'].try_number = 1
    context['ti'].task = Mock()
    context['ti'].task.task_type = 'NextflowOperator'
    context['task_instance'] = context['ti']

    context['dag_run'].dag_id = 'test_dag'
    context['dag_run'].run_id = 'manual__20240101t123045'
    context['dag_run'].conf = {
        'genome_uuid': ['uuid-123'],
        'skip_pipeline': [],
    }

    return context


# ============================================================================
# TEST DynamicNextflowCommandBuilder
# ============================================================================

class TestDynamicNextflowCommandBuilder:
    """Test suite for DynamicNextflowCommandBuilder class."""

    @patch('ensemblslurm.operators.nextflow.Variable')
    def test_build_command_basic(self, mock_variable, mock_context):
        """Test building a basic Nextflow command."""
        mock_variable.get.return_value = "ens-nf-weblog@2.10.2"
        mock_context['params'] = {
            'work_dir': '/test/work',
            'web_log_uri': 'https://log.ebi.ac.uk',
        }

        builder = DynamicNextflowCommandBuilder()
        command = builder.build_command(
            base_command="nextflow run main.nf",
            job_name="test_job",
            context=mock_context,
        )

        assert "nextflow run main.nf" in command
        assert "-work-dir /test/work" in command
        assert f"-name {nextflow_run_name('test_job_1')}" in command
        assert "-resume" in command
        assert "export NXF_WORK=" in command
        assert "mkdir -p" in command

    @patch('ensemblslurm.operators.nextflow.Variable')
    def test_build_command_missing_work_dir_raises(self, mock_variable, mock_context):
        """Test that missing work_dir raises ValueError."""
        mock_variable.get.return_value = "ens-nf-weblog@2.10.2"
        mock_context['params'] = {'web_log_uri': 'https://log.ebi.ac.uk'}

        builder = DynamicNextflowCommandBuilder()

        with pytest.raises(ValueError, match="Missing required params"):
            builder.build_command(
                base_command="nextflow run main.nf",
                job_name="test_job",
                context=mock_context,
            )

    @patch('ensemblslurm.operators.nextflow.Variable')
    def test_build_command_missing_web_log_uri_raises(self, mock_variable, mock_context):
        """Test that missing web_log_uri raises ValueError."""
        mock_variable.get.return_value = "ens-nf-weblog@2.10.2"
        mock_context['params'] = {'work_dir': '/test/work'}

        builder = DynamicNextflowCommandBuilder()

        with pytest.raises(ValueError, match="Missing required params"):
            builder.build_command(
                base_command="nextflow run main.nf",
                job_name="test_job",
                context=mock_context,
            )

    @patch('ensemblslurm.operators.nextflow.Variable')
    def test_build_command_includes_genome_uuid(self, mock_variable, mock_context):
        """Test that genome_uuid from dag_run conf is passed as a comma-separated flag."""
        mock_variable.get.return_value = "ens-nf-weblog@2.10.2"
        mock_context['params'] = {
            'work_dir': '/test/work',
            'web_log_uri': 'https://log.ebi.ac.uk',
        }
        mock_context['dag_run'].conf = {'genome_uuid': ['uuid-1', 'uuid-2']}

        builder = DynamicNextflowCommandBuilder()
        command = builder.build_command(
            base_command="nextflow run main.nf",
            job_name="test_job",
            context=mock_context,
        )

        assert "--genome_uuid uuid-1,uuid-2" in command

    @patch('ensemblslurm.operators.nextflow.Variable')
    def test_build_command_includes_antispecies(self, mock_variable, mock_context):
        """Test that antispecies from dag_run conf is passed as a comma-separated flag."""
        mock_variable.get.return_value = "ens-nf-weblog@2.10.2"
        mock_context['params'] = {
            'work_dir': '/test/work',
            'web_log_uri': 'https://log.ebi.ac.uk',
        }
        mock_context['dag_run'].conf = {'antispecies': ['sp1', 'sp2']}

        builder = DynamicNextflowCommandBuilder()
        command = builder.build_command(
            base_command="nextflow run main.nf",
            job_name="test_job",
            context=mock_context,
        )

        assert "--antispecies sp1,sp2" in command

    @patch('ensemblslurm.operators.nextflow.Variable')
    def test_build_command_scalar_dynamic_value(self, mock_variable, mock_context):
        """Test that a scalar (non-list) dynamic value is stringified rather than joined."""
        mock_variable.get.return_value = "ens-nf-weblog@2.10.2"
        mock_context['params'] = {
            'work_dir': '/test/work',
            'web_log_uri': 'https://log.ebi.ac.uk',
        }
        mock_context['dag_run'].conf = {'genome_uuid': 'single-uuid'}

        builder = DynamicNextflowCommandBuilder()
        command = builder.build_command(
            base_command="nextflow run main.nf",
            job_name="test_job",
            context=mock_context,
        )

        assert "--genome_uuid single-uuid" in command

    @patch('ensemblslurm.operators.nextflow.Variable')
    def test_build_command_no_dynamic_args_when_absent(self, mock_variable, mock_context):
        """Test that no --genome_uuid/--antispecies flags appear when absent from conf."""
        mock_variable.get.return_value = "ens-nf-weblog@2.10.2"
        mock_context['params'] = {
            'work_dir': '/test/work',
            'web_log_uri': 'https://log.ebi.ac.uk',
        }
        mock_context['dag_run'].conf = {}

        builder = DynamicNextflowCommandBuilder()
        command = builder.build_command(
            base_command="nextflow run main.nf",
            job_name="test_job",
            context=mock_context,
        )

        assert "--genome_uuid" not in command
        assert "--antispecies" not in command

    @patch('ensemblslurm.operators.nextflow.Variable')
    def test_build_command_includes_report_and_trace(self, mock_variable, mock_context):
        """Test that -with-report and -with-trace paths are included."""
        mock_variable.get.return_value = "ens-nf-weblog@2.10.2"
        mock_context['params'] = {
            'work_dir': '/test/work',
            'web_log_uri': 'https://log.ebi.ac.uk',
        }

        builder = DynamicNextflowCommandBuilder()
        command = builder.build_command(
            base_command="nextflow run main.nf",
            job_name="test_job",
            context=mock_context,
        )

        assert "-with-report /test/work/test_job_1_report.html" in command
        assert "-with-trace /test/work/test_job_1_trace.txt" in command

    @patch('ensemblslurm.operators.nextflow.Variable')
    def test_build_command_try_number_in_name(self, mock_variable, mock_context):
        """Test that retry number is reflected in the -name flag."""
        mock_variable.get.return_value = "ens-nf-weblog@2.10.2"
        mock_context['ti'].try_number = 5
        mock_context['params'] = {
            'work_dir': '/test/work',
            'web_log_uri': 'https://log.ebi.ac.uk',
        }

        builder = DynamicNextflowCommandBuilder()
        command = builder.build_command(
            base_command="nextflow run main.nf",
            job_name="test_job",
            context=mock_context,
        )

        assert f"-name {nextflow_run_name('test_job_5')}" in command


# ============================================================================
# TEST fail_on_ignore (errorStrategy 'ignore')
# ============================================================================

def _build(mock_context, work_dir='/test/work', base_command="nextflow run main.nf", **builder_kwargs):
    mock_context['params'] = {'work_dir': work_dir, 'web_log_uri': 'https://log.ebi.ac.uk'}
    with patch('ensemblslurm.operators.nextflow.Variable') as mock_variable:
        mock_variable.get.return_value = "ens-nf-weblog@2.10.2"
        return DynamicNextflowCommandBuilder(**builder_kwargs).build_command(
            base_command=base_command, job_name="test_job", context=mock_context,
        )


class TestFailOnIgnore:
    """Nextflow exits 0 when failed tasks are ignored, unless workflow.failOnIgnore is set."""

    def test_config_written_and_passed_by_default(self, mock_context):
        command = _build(mock_context)

        assert 'cat > "/test/work/.test_job_1_airflow.config"' in command
        assert "workflow.failOnIgnore = true" in command
        assert "-c /test/work/.test_job_1_airflow.config -resume" in command

    def test_config_written_before_nextflow_runs(self, mock_context):
        command = _build(mock_context)

        assert command.index("workflow.failOnIgnore = true") < command.index("nextflow run main.nf")

    @pytest.mark.parametrize("value", [False, "false", "0"])
    def test_disabled_leaves_nextflow_default(self, mock_context, value):
        command = _build(mock_context, fail_on_ignore=value)

        assert "failOnIgnore" not in command
        assert "report.overwrite = true" in command  # the restart config is still written
        assert "-resume" in command

    @patch('ensemblslurm.operators.ensembl_bash.SlurmClientFactory')
    @patch.dict(os.environ, {'SLURM_JWT': 'test-token'}, clear=False)
    def test_operator_passes_flag_to_builder(self, mock_factory):
        default = NextflowOperator(task_id="nf_default", bash_command="nextflow run main.nf")
        disabled = NextflowOperator(task_id="nf_off", bash_command="nextflow run main.nf", fail_on_ignore=False)

        assert default.command_builder.fail_on_ignore is True
        assert disabled.command_builder.fail_on_ignore is False

    @pytest.mark.parametrize("command", [
        "nextflow -C only.config run main.nf",
        "module load nextflow\nnextflow -q -C only.config run main.nf --step x",
        "nextflow \\\n    -C only.config \\\n    run main.nf",
        "$NXF_HOME/bin/nextflow -C only.config run main.nf",
    ])
    def test_exclusive_config_warns(self, mock_context, caplog, command):
        """-C makes Nextflow skip every -c file, so failOnIgnore would silently not apply."""
        with caplog.at_level("WARNING", logger="ensemblslurm.operators.nextflow"):
            command_out = _build(mock_context, base_command=command)

        assert uses_exclusive_config(command)
        assert any("uses -C" in r.message for r in caplog.records)
        assert "-c /test/work/.test_job_1_airflow.config" in command_out  # still added; harmless

    @pytest.mark.parametrize("command", [
        "nextflow run main.nf -c refget.config -profile slurm",
        "nextflow main.nf -c a.config -c b.config",
        "tar -C /tmp -xf data.tar\nnextflow run main.nf -c refget.config",
        "make -C src && nextflow run main.nf",
        "echo nextflow\ncp -C x y",
    ])
    def test_no_warning_without_nextflow_dash_capital_c(self, mock_context, caplog, command):
        with caplog.at_level("WARNING", logger="ensemblslurm.operators.nextflow"):
            _build(mock_context, base_command=command)

        assert not uses_exclusive_config(command)
        assert not any("uses -C" in r.message for r in caplog.records)

    def test_no_warning_when_fail_on_ignore_disabled(self, mock_context, caplog):
        with caplog.at_level("WARNING", logger="ensemblslurm.operators.nextflow"):
            _build(mock_context, base_command="nextflow -C only.config run main.nf", fail_on_ignore=False)

        assert not any("uses -C" in r.message for r in caplog.records)


# ============================================================================
# TEST automatic restart (TIMEOUT / NODE_FAIL / PREEMPTED resubmits the same script)
# ============================================================================

def _env_without_restart(**extra):
    env = {k: v for k, v in os.environ.items() if k != "ENSEMBLSLURM_RESTART"}
    env.update(extra)
    return env


class TestRestartRunName:
    """A restart reruns the same script; Nextflow refuses a run name it has already used."""

    @pytest.mark.parametrize("extra_env, expected", [
        ({}, "test_job_1"),  # first submission: unchanged
        ({"ENSEMBLSLURM_RESTART": "2"}, "test_job_1-r2"),  # second automatic restart
    ])
    def test_run_name_expands_in_shell(self, extra_env, expected):
        result = subprocess.run(
            ["bash", "-c", f"printf %s {nextflow_run_name('test_job_1')}"],
            capture_output=True, text=True, env=_env_without_restart(**extra_env),
        )

        assert result.stdout == expected

    def test_report_and_trace_overwrite_configured(self, mock_context):
        command = _build(mock_context)

        assert "report.overwrite = true" in command
        assert "trace.overwrite = true" in command
        # file names do not carry the restart suffix, so slurm_runs and the log upload still find them
        assert "-with-report /test/work/test_job_1_report.html" in command
        assert "-with-trace /test/work/test_job_1_trace.txt" in command


SIMPLE_PIPELINE = """
process HELLO {
    output:
    stdout
    script:
    "echo hello"
}
workflow {
    HELLO()
}
"""


@pytest.mark.skipif(shutil.which("nextflow") is None, reason="needs nextflow (>= 24.10) on PATH")
def test_restart_with_real_nextflow(tmp_path, mock_context):
    """Rerun the same job script as _restart_job does: it must resume, not die on the run name."""
    (tmp_path / "main.nf").write_text(SIMPLE_PIPELINE)
    work_dir = tmp_path / "work"
    script = _build(mock_context, work_dir=str(work_dir), base_command=f"nextflow -q run {tmp_path / 'main.nf'}")

    def run(**extra_env):
        return subprocess.run(
            ["bash", "-c", script], capture_output=True, text=True, timeout=300, env=_env_without_restart(**extra_env)
        )

    first = run()
    assert first.returncode == 0, first.stdout + first.stderr

    same_name = run()  # what a restart did before: same -name
    assert same_name.returncode != 0
    assert "already used" in same_name.stdout + same_name.stderr

    restart = run(ENSEMBLSLURM_RESTART="1")
    assert restart.returncode == 0, restart.stdout + restart.stderr
    assert "test_job_1-r1" in (work_dir / "test_job_1_report.html").read_text()  # report rewritten
    assert "CACHED" in (work_dir / "test_job_1_trace.txt").read_text()  # -resume reused the first run


IGNORING_PIPELINE = """
process IGNORED {
    errorStrategy 'ignore'
    tag "$x"
    input: val x
    output: val x
    script: "if [ $x = b ]; then exit 3; fi; echo ok"
}
process RETRIED {
    errorStrategy { task.attempt < 2 ? 'retry' : 'terminate' }
    maxRetries 2
    script: "if [ ${task.attempt} = 1 ]; then exit 4; fi; echo ok"
}
workflow {
    IGNORED(channel.of('a', 'b', 'c'))
    RETRIED()
}
"""

CLEAN_PIPELINE = """
process RETRIED {
    errorStrategy { task.attempt < 2 ? 'retry' : 'terminate' }
    maxRetries 2
    script: "if [ ${task.attempt} = 1 ]; then exit 4; fi; echo ok"
}
workflow {
    RETRIED()
}
"""


@pytest.mark.skipif(shutil.which("nextflow") is None, reason="needs nextflow (>= 24.10) on PATH")
@pytest.mark.parametrize(
    "pipeline, fail_on_ignore, expected_rc",
    [
        (IGNORING_PIPELINE, True, 1),  # one task ignored -> run fails
        (IGNORING_PIPELINE, False, 0),  # Nextflow default: ignored failures still exit 0
        (CLEAN_PIPELINE, True, 0),  # failed once, passed on retry: not an ignored task
    ],
)
def test_fail_on_ignore_with_real_nextflow(tmp_path, mock_context, pipeline, fail_on_ignore, expected_rc):
    """Run the generated job script with a real Nextflow, so the config is known to take effect."""
    (tmp_path / "main.nf").write_text(pipeline)
    script = _build(
        mock_context,
        work_dir=str(tmp_path / "work"),
        base_command=f"nextflow -q run {tmp_path / 'main.nf'}",
        fail_on_ignore=fail_on_ignore,
    )

    result = subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=300)

    assert result.returncode == expected_rc, result.stdout + result.stderr


# ============================================================================
# TEST NextflowOperator
# ============================================================================

class TestNextflowOperator:
    """Test suite for NextflowOperator class."""

    @patch('ensemblslurm.operators.ensembl_bash.SlurmClientFactory')
    @patch.dict(os.environ, {'SLURM_JWT': 'test-token'}, clear=False)
    def test_default_command_builder(self, mock_factory):
        """Test that a DynamicNextflowCommandBuilder is used by default."""
        operator = NextflowOperator(
            task_id="nf_task",
            bash_command="nextflow run main.nf",
        )

        assert isinstance(operator.command_builder, DynamicNextflowCommandBuilder)

    @patch('ensemblslurm.operators.ensembl_bash.SlurmClientFactory')
    @patch.dict(os.environ, {'SLURM_JWT': 'test-token'}, clear=False)
    def test_custom_command_builder_injected(self, mock_factory):
        """Test that an injected command_builder is used instead of the default."""
        custom_builder = Mock()

        operator = NextflowOperator(
            task_id="nf_task",
            bash_command="nextflow run main.nf",
            command_builder=custom_builder,
        )

        assert operator.command_builder is custom_builder

    @patch('ensemblslurm.operators.nextflow.Variable')
    @patch('ensemblslurm.operators.ensembl_bash.SlurmClientFactory')
    @patch.dict(os.environ, {'SLURM_JWT': 'test-token'}, clear=False)
    def test_pre_execute_builds_command(self, mock_factory, mock_variable, mock_context):
        """Test pre_execute prepares the Nextflow command and sets ensembl_cmd."""
        mock_variable.get.return_value = "ens-nf-weblog@2.10.2"

        operator = NextflowOperator(
            task_id="nf_task",
            bash_command="nextflow run main.nf",
        )

        operator.pre_execute(mock_context)

        assert operator.ensembl_cmd is not None
        assert "nextflow run main.nf" in operator.ensembl_cmd
        assert operator.job_name is not None
        assert mock_context['params']['work_dir'] == os.path.join(operator.cwd, operator.job_name)

    @patch('ensemblslurm.operators.nextflow.Variable')
    @patch('ensemblslurm.operators.ensembl_bash.SlurmClientFactory')
    @patch.dict(os.environ, {'SLURM_JWT': 'test-token'}, clear=False)
    def test_pre_execute_uses_custom_job_name(self, mock_factory, mock_variable, mock_context):
        """Test pre_execute honors an explicitly provided job_name."""
        mock_variable.get.return_value = "ens-nf-weblog@2.10.2"

        operator = NextflowOperator(
            task_id="nf_task",
            bash_command="nextflow run main.nf",
            job_name="my_nf_job",
        )

        operator.pre_execute(mock_context)

        assert operator.job_name == "my_nf_job"
        assert f"-name {nextflow_run_name('my_nf_job_1')}" in operator.ensembl_cmd

    @patch('ensemblslurm.operators.ensembl_bash.SlurmClientFactory')
    @patch.dict(os.environ, {'SLURM_JWT': 'test-token'}, clear=False)
    def test_pre_execute_error_raises_with_slack_notification(self, mock_factory, mock_context):
        """Test that a failure during pre_execute is wrapped in AirflowExceptionWithSlackNotification."""
        failing_builder = Mock()
        failing_builder.build_command.side_effect = ValueError("boom")

        operator = NextflowOperator(
            task_id="nf_task",
            bash_command="nextflow run main.nf",
            command_builder=failing_builder,
        )

        with patch('ensemblslurm.operators.ensembl_bash.EnsemblSlackNotifier'), \
             patch('ensemblslurm.operators.ensembl_bash.Variable') as mock_var:
            mock_var.get.return_value = False
            with pytest.raises(AirflowExceptionWithSlackNotification):
                operator.pre_execute(mock_context)

    @patch('ensemblslurm.operators.ensembl_bash.SlurmClientFactory')
    @patch.dict(os.environ, {'SLURM_JWT': 'test-token'}, clear=False)
    def test_on_kill_no_subprocess_hook(self, mock_factory):
        """Test on_kill does not raise when no subprocess_hook is set."""
        operator = NextflowOperator(
            task_id="nf_task",
            bash_command="nextflow run main.nf",
        )

        # Should not raise
        operator.on_kill()

    @patch('ensemblslurm.operators.ensembl_bash.SlurmClientFactory')
    @patch.dict(os.environ, {'SLURM_JWT': 'test-token'}, clear=False)
    def test_on_kill_sends_sigterm_when_subprocess_hook_present(self, mock_factory):
        """Test on_kill delegates to subprocess_hook.send_sigterm when present."""
        operator = NextflowOperator(
            task_id="nf_task",
            bash_command="nextflow run main.nf",
        )
        operator.subprocess_hook = Mock()

        operator.on_kill()

        operator.subprocess_hook.send_sigterm.assert_called_once()


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])
