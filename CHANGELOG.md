# Changelog

All notable changes to `airflow-providers-ensemblslurm` are recorded in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Release tags follow the
Apache Airflow version the provider is pinned to: tag `3.3.1` pins `apache-airflow==3.3.1`.

## [Unreleased]

### Added

- **Nextflow runs fail when a failed task is ignored.** With `errorStrategy 'ignore'`, Nextflow exits 0
  even when tasks failed, so the Slurm job and the Airflow task passed. `NextflowOperator` now passes
  Nextflow an extra config file (`-c`) containing `workflow.failOnIgnore = true`, so such a run exits
  non-zero and the task fails. A task that fails and then passes on retry still counts as a success.
  Needs Nextflow 24.10 or newer.
  - New `NextflowOperator` parameter `fail_on_ignore` (default `true`). Set `fail_on_ignore: false` in
    the DAG YAML for pipelines where ignored failures are expected.
  - Configs passed with `-c` in `bash_command` still apply; Nextflow merges them with this file.
  - If the `nextflow` command uses `-C`, Nextflow skips every `-c` file, so the task log warns that
    `failOnIgnore` will not apply.
- **Slurm logs in object storage (ObjectScale).** With `slurm_log_store = objectscale`, a datamover
  job uploads the head job's `.out`/`.err` and Nextflow report to
  `s3://<bucket>/<prefix>/<job_name>/try_<n>/`. Each file gets its own short-lived pre-signed upload URL,
  so HPC needs no object-store credentials. The end of the `.out`/`.err` (up to 5 MB) is read back
  into the Airflow task log.
  - Settings are read from `dag_run.conf` first, then Airflow Variables:

    | Setting | Default |
    |---|---|
    | `slurm_log_store` | `nfs` (the existing shared-NFS copy); `objectscale` turns this on |
    | `slurm_log_bucket` | none; required for `objectscale` |
    | `slurm_log_prefix` | none |
    | `slurm_log_conn_id` | `objectscale_default` |
    | `slurm_log_url_expiry` | `3600` seconds |

  - New optional install extra `objectstore`, which adds `apache-airflow-providers-amazon`:
    `pip install "airflow-providers-ensemblslurm[objectstore]"`.
- **Slurm credentials from Airflow connections.** Each user's JWT can live in a connection named
  `slurm_jwt_<airflow_username>` instead of a CI/CD-deployed environment variable.
  - New operator and `@ensemblslurm_task` parameter `slurm_conn_id`, usable in DAGs and task YAML.
    Without it, a task that runs as Slurm user `svc_admin` uses `slurm_jwt_svc_admin`.
  - Without `slurm_conn_id`, the connection is `slurm_jwt_<slurm user>`; the Slurm user defaults to
    `DEFAULT_SLURM_USER` (the admin/service account).
  - Only the admin/service account (`DEFAULT_SLURM_USER`; configurable with `[ensemblslurm] env_fallback_slurm_users`)
    may still fall back to the `SLURM_JWT_<USER>` / `SLURM_JWT` environment variables when its connection
    is missing. A task for any other Slurm user fails without its connection. Existing deployments keep
    working while every task runs as the admin/service account.
  - New `slurm` connection type (`SlurmHook`), with UI fields for the slurmrestd URL, Slurm user and JWT.
    `http` connections work too.
  - Credentials are resolved when the task runs, so a DAG no longer needs a token to be parsed.
  - `SlurmJobTrigger` stores only the connection id, and the triggerer reads the token itself.
  - A `slurm_conn_id` that names a missing connection fails the task instead of falling back to the
    environment.
  - Tokens are checked against their `sun` (owner) and `exp` (expiry) claims. For a connection, a wrong
    owner or an expired token fails the task; for the environment, both are only logged. A warning is
    logged 14 days before expiry.
  - If a connection disappears while a task is deferred, the trigger reports the error to the task instead
    of polling with another token. A triggerer with no token at all now fails the task with the reason
    instead of crashing the trigger.
- **Each user sees only their own Slurm connection.** New `EnsemblFabAuthManager` (optional extra
  `fab`): a non-admin user can list, create, edit, test and delete only `slurm_jwt_<username>`. Admins
  (configurable with `[ensemblslurm] connection_admin_roles`) keep FAB's normal behaviour. A provider
  plugin adds the API middleware this needs. It covers the UI and REST API only, not connections read
  by running tasks.
- **Shared HTTP session for Slurm REST calls.** pyslurmutils opened a new connection through the
  outbound proxy for every call; under load the proxy refused connections and one error failed the task.
  - Connections are now reused, and every call has a timeout (10 s to connect, 60 s to read).
  - Connection failures are retried with backoff.
  - Read errors and 502/503/504 responses are retried for GET and DELETE only, so a job is never
    submitted twice.

### Changed

- The default `check_interval` is now 300 s (was 120 s). It is also the `SlurmJobTrigger` poll
  interval, so a finished job can take up to 5 minutes to be noticed.
- With `run_defer=0`, the operator waits `check_interval` between status checks (was a fixed 30 s).
- The operator no longer checks the job status itself before deferring, or when a task deferred on the
  old `TimeDeltaTrigger` resumes. `SlurmJobTrigger` does that check and tolerates temporary Slurm or
  proxy errors; a single proxy timeout at that point used to fail the task.
- `copy_k8s_logs()` is replaced by `upload_job_artifacts()`. `copy_k8s_logs()` remains as an alias
  that copies to NFS.
- A failure to fetch Slurm logs is logged and no longer fails the task or hides the job's own result.

### Fixed

- **Automatic restarts of Nextflow jobs failed straight away.** A restart after `TIMEOUT`, `NODE_FAIL`
  or `PREEMPTED` resubmitted the same script within the same Airflow try, so it passed the same
  `-name <job_name>_<try>` and Nextflow exited with "Run name ... has been already used". The restart
  now sets `ENSEMBLSLURM_RESTART=<n>` in the new job's environment, and the run name becomes
  `<job_name>_<try>-r<n>`. The first submission keeps `<job_name>_<try>`. Applies to
  `NextflowOperator`, `HiveNextflowOperator` and the Nextflow wrapper of `EnsemblBashOperator`.
  - `NextflowOperator` also sets `report.overwrite` and `trace.overwrite`, so the restarted run
    replaces the first attempt's report and trace. Before, Nextflow refused to overwrite them and the
    stale ones were kept. The file names stay `<job_name>_<try>_report.html` and `_trace.txt`.

### Upgrade notes

- A task whose Slurm user is not the admin/service account (`slurm_user:` in the YAML, or a `SLURM_USER` environment
  variable) now needs a `slurm_jwt_<user>` connection; it no longer uses `SLURM_JWT_<USER>` / `SLURM_JWT`.
  To keep the old behaviour for more accounts, set
  `AIRFLOW__ENSEMBLSLURM__ENV_FALLBACK_SLURM_USERS=svc_admin,team_a`.
- As soon as a `slurm_jwt_<user>` connection exists for the admin/service account (for example
  `slurm_jwt_svc_admin`), tasks that run as that account use its token instead
  of `SLURM_JWT`. Create it with a valid token before removing the environment variable.
- The connection has to be readable in both the worker and the triggerer. Airflow 3 serves both through
  the Execution API, so no extra setup is needed.
- Triggers deferred by this version carry a new `slurm_conn_id` argument. Rolling the provider back while
  such tasks are deferred fails those triggers; let them finish first.
- DAGs whose pipeline deliberately uses `errorStrategy 'ignore'` now fail when a task is ignored. Set
  `fail_on_ignore: false` for them, for example in `variation_search_index.yml`.
- `objectscale` needs `apache-airflow-providers-amazon` in the Airflow image, and an Amazon Web Services
  connection pointing at ObjectScale (`endpoint_url` in its Extra). Without them, Slurm logs are skipped
  and the task log says why; the task itself is unaffected.

## [3.3.1] - 2026-10-24

Pinned to Apache Airflow 3.3.1. Includes [#4] and [#6].

### Added

- **`SlurmJobTrigger`.** A task now defers once per Slurm job, and the triggerer polls Slurm until the
  job ends. Before, the task re-deferred on a new `TimeDeltaTrigger` every `check_interval`, which
  resumed a worker on every poll.
  - The trigger gives up after 5 consecutive errors, or after 15 polls stuck at `UNKNOWN`.
  - The Slurm JWT is read from the triggerer's environment and is never stored in the trigger table.
- **Automatic restart** of the head job after `TIMEOUT`, `NODE_FAIL` or `PREEMPTED`, up to
  `max_restarts` times (new parameter, default 2). Nextflow's `-resume` skips work already done.
  `FAILED`, `OUT_OF_MEMORY` and `CANCELLED` are not restarted.
- **Child-job cleanup.** When a head job ends in anything other than `COMPLETED`, its still-active child
  jobs (eHive workers and inner Nextflow tasks, named `<job_name>-…`) are cancelled, before any restart.
- **Per-user Slurm tokens.** `SLURM_JWT_<USER>` (for example `SLURM_JWT_TEAM_A`) is used before the
  shared `SLURM_JWT`, since slurmrestd runs a job as the token's owner.
- `post_execute` logs a formatted summary table: task, job name and ID, status, directories and command.
- Test suites for `HiveNextflowOperator`, `NextflowOperator`, `@ensemblslurm_task` and the Slack hook.

### Changed

- Dependency pins: `apache-airflow` 3.1.8 → 3.3.1, `apache-airflow-providers-slack` 9.0.0 → 9.10.2,
  `apache-airflow-client` 3.0.2 → 3.3.0.
- `Variable` is imported from the Task SDK (`airflow.sdk`) everywhere.
- The 80-character job-name limit now applies only to `HiveNextflowOperator`, where it is an eHive
  `pipeline_name` limit, instead of to every operator.
- `get_job_status_from_slurmdb` accepts `max_retries` and `retry_delay` (previously fixed at
  3 attempts, 300 s apart).

### Fixed

- `slack_notification_enable` set to `"False"` or `"0"` in an Airflow Variable no longer turns
  notifications on. Variables are strings, so any non-empty value used to count as enabled.
- `@ensemblslurm_task`:
  - functions with required arguments no longer raise `TypeError` when the DAG is parsed;
  - the decorator line is no longer copied into the remote script, where it raised `NameError`;
  - the generated script is quoted correctly, so it no longer fails with `SyntaxError` on every run;
  - function names in the generated script's messages are filled in.

## [3.1.8] - 2026-06-14

First tagged release, also tagged `v1.0.0`. Pinned to Apache Airflow 3.1.8. Includes [#1], [#2] and [#3].

### Added

- `EnsemblBashOperator`: runs a bash command as a Slurm job through slurmrestd and monitors it,
  deferred by default (`run_defer=1`).
- `NextflowOperator` and `HiveNextflowOperator` for Nextflow and eHive pipelines. Nextflow runs get
  `-work-dir`, `-name <job_name>_<try>`, `-with-report`, `-with-trace` and `-resume`.
- `@ensemblslurm_task` decorator to run a Python function as a Slurm job.
- Slack failure notifications, an Elasticsearch client for pipeline event records, and a YAML-driven
  task-group builder.
- Duplicate-job protection: if an active Slurm job with the same name exists, the operator monitors it
  instead of submitting a new one.
- Job details (`job_id`, `job_name`, user) are pushed to XCom as `job_info`.
- `EnsemblBashOperator` and `NextflowOperator` load environment variables (`env_vars`) into the job.
- After a job ends, a job on the `datamover` partition copies its `.out`/`.err` and Nextflow report to
  the shared NFS log folder, and the logs are printed into the Airflow task log.
- The terminal states `OUT_OF_MEMORY`, `NODE_FAIL`, `REVOKED`, `SPECIAL_EXIT` and `PREEMPTED` are
  recognised, so jobs ending that way no longer look as if they are still running.

### Fixed

- Tasks listed in `skip_pipeline` are marked `SKIPPED` without submitting a job ([#3]).

[Unreleased]: https://github.com/Ensembl/airflow-providers-ensemblslurm/compare/3.3.1...HEAD
[3.3.1]: https://github.com/Ensembl/airflow-providers-ensemblslurm/compare/3.1.8...3.3.1
[3.1.8]: https://github.com/Ensembl/airflow-providers-ensemblslurm/releases/tag/3.1.8
[#1]: https://github.com/Ensembl/airflow-providers-ensemblslurm/pull/1
[#2]: https://github.com/Ensembl/airflow-providers-ensemblslurm/pull/2
[#3]: https://github.com/Ensembl/airflow-providers-ensemblslurm/pull/3
[#4]: https://github.com/Ensembl/airflow-providers-ensemblslurm/pull/4
[#6]: https://github.com/Ensembl/airflow-providers-ensemblslurm/pull/6
