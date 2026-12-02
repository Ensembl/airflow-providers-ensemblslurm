<p align="center">
  <a href="https://www.airflow.apache.org">
    <img alt="Airflow" src="https://cwiki.apache.org/confluence/download/attachments/145723561/airflow_transparent.png?api=v2" width="60" />
  </a>
</p>
<h1 align="center">
  Airflow Ensembl Slurm Provider
</h1>
  <h3 align="center">
  Apache Airflow provider package for Ensembl Slurm integration
</h3>

<br/>

This repository provides an Apache Airflow provider package for integrating with Ensembl's Slurm-based infrastructure. The provider includes custom operators, hooks, and utilities for managing Slurm job submissions and monitoring within Airflow workflows.

## Features

- **Ensembl Bash Operator**: Custom operator for executing bash commands with Ensembl-specific configurations
- **@ensemblslurm_task Decorator**: Pythonic decorator for running Python functions as Slurm jobs (similar to @docker_task)
- **Ensembl Slurm Client**: Integration with Ensembl's Slurm database API
- **Elasticsearch Client**: ES client utilities for logging and monitoring
- **Slack Callbacks**: Custom callback functions for Slack notifications
- **Example DAGs**: Sample DAGs demonstrating both operator and decorator usage

## Installation

```bash
pip install airflow-providers-ensemblslurm
```

Or install from source:

```bash
git clone git@gitlab.ebi.ac.uk:ensembl-production/airflow-providers-ensemblslurm.git
cd airflow-providers-ensemblslurm
pip install .
```


## Usage

```shell
# Start Airflow standalone server and test the example
export AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_STORAGE_PATH=`pwd`/examples/airflow_dags
export AIRFLOW__CORE__DAGS_FOLDER=`pwd`/examples/airflow_dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__LOAD_EXAMPLES=False

#export SLURM_JWT=`set codon slurm ens2020 user JWT`
export AIRFLOW__CORE__EXECUTOR=LocalExecutor

airflow standalone

````



## Slurm credentials (connections)

Each Airflow user keeps their Slurm JWT in an Airflow connection named `slurm_jwt_<airflow_username>`
(`ensemblslurm.hooks.slurm.slurm_conn_id_for(username)` builds the name):

| Field | Value |
|---|---|
| Connection type | `slurm` (registered by this provider) or `http` |
| Host | slurmrestd URL, e.g. `https://codon-slurm-restd.ebi.ac.uk` |
| Login | the Slurm account that owns the token; jobs run as this account |
| Password | the JWT |
| Extra | optional, `{"api_version": "0.0.42"}` |

```shell
airflow connections add slurm_jwt_vinay --conn-type slurm \
    --conn-host https://codon-slurm-restd.ebi.ac.uk --conn-login vinay --conn-password "$JWT"
```

Use it from a task YAML (`slurm_conn_id: slurm_jwt_vinay`), an operator argument, or for a whole DAG with
`default_args={"slurm_conn_id": "slurm_jwt_vinay"}`. It is never read from `dag_run.conf`.

The credentials are resolved when the task runs, not when the DAG is parsed:

1. `slurm_conn_id`, if set. Explicit `slurm_uri`, `slurm_api_version` and `cwd` still override the
   connection; an explicit `slurm_user` must match its Login. If the connection does not exist, the task
   fails.
2. Otherwise `slurm_jwt_<slurm user>`, where the Slurm user is `slurm_user`, else `SLURM_USER`, else
   `ens2020`. The connection's Login must be that user.
3. If that connection does not exist, only the admin/service accounts in
   `[ensemblslurm] env_fallback_slurm_users` (default `ens2020`) fall back to the environment, as before:
   `SLURM_JWT_<USER>` (e.g. `SLURM_JWT_ENS2020`), then `SLURM_JWT`. A task for any other Slurm user fails,
   so it can never run with another account's deployed token.

An explicit `slurm_jwt` argument skips connections. The deferred trigger stores only the connection id and
the triggerer reads the token itself, so the JWT is never written to the trigger table.

Each run checks the token's `sun` (owner) and `exp` (expiry) claims. The signature is not checked, since
only slurmrestd can do that.
- **Token from a connection:** the task fails if the owner is not the connection's Login (slurmrestd would
  run the job as the owner) or if the token has expired.
- **Token from the environment:** both problems are only logged, so the fallback behaves as before.
- **Any token:** a warning is logged when it expires within 14 days.

If a connection is deleted while a task is deferred, the trigger stops and the task fails with that reason.
It does not poll with the environment's token, which may belong to another user. The Slurm job keeps
running; restore the connection and clear the task to reattach to it.

### Each user sees only their own Slurm connection

Airflow users are created per team (`ens2020`, `ensftp`, `compara`, ...). With
`EnsemblFabAuthManager`, a non-admin user can list, create, edit (rotate the token), test and delete
exactly one connection, `slurm_jwt_<their username>`; every other connection is hidden and returns 403.
Users with a role in `[ensemblslurm] connection_admin_roles` (default `Admin`) see everything.

Enable it in the API server, which already has `apache-airflow-providers-fab`:

```yaml
# Helm values, config.core
auth_manager: "ensemblslurm.auth.fab_auth_manager.EnsemblFabAuthManager"
```

Give team users the `User` role plus a role with Connections permissions only, not `Op`, which would
also open Variables, Pools and so on:

```shell
airflow roles create SlurmConnections
airflow roles add-perms SlurmConnections -r Connections -a can_read can_create can_edit can_delete
airflow roles add-perms SlurmConnections -r Connections Admin -a menu_access
airflow users add-role -u compara -r SlurmConnections
```

Creating a connection sends its id only in the request body, so the provider registers a small API
middleware (plugin `ensemblslurm_auth`) that passes the id to the auth manager. If the plugin is not
loaded, non-admin users cannot create connections at all.

This controls the UI and REST API only. A running task reads connections through the Execution API,
which does not ask the auth manager, so any DAG can still use any connection id.

## Repository Structure

```bash
├── LICENSE
├── README.md
├── ensemblslurm/                   # Main package directory
│   ├── __init__.py
│   ├── clients/                    # Client libraries
│   │   ├── __init__.py
│   │   ├── ensembl_slurmdb_api/   # Slurm database API client
│   │   │   ├── __init__.py
│   │   │   └── ensembl_slurm_client.py
│   │   └── es_client.py           # Elasticsearch client
│   ├── decorators/                 # Task decorators
│   │   ├── __init__.py
│   │   └── slurm.py               # @ensemblslurm_task decorator
│   ├── example_dags/
│   │   ├── slurm_dag.py           # Example Slurm DAG
│   │   ├── slurm_decorator_example.py  # Decorator usage examples
│   │   ├── ensemblslurm_task_examples.py  # Comprehensive decorator examples
│   │   ├── module_loading_example.py  # Module loading examples
│   │   ├── decorator_with_returns.py  # Return value examples
│   │   └── quickstart_ensemblslurm_task.py  # Quick start guide
│   ├── hooks/
│   │   ├── __init__.py
│   │   ├── ensembl_callbacks.py   # Custom callback functions
│   │   └── ensembl_slack.py       # Slack integration hooks
│   └── operators/
│       ├── __init__.py
│       └── ensembl_bash.py        # Ensembl Bash operator
├── pyproject.toml
└── tests/
    ├── __init__.py
    └── operators/
        ├── __init__.py
        └── test_ensembl_bash_operator.py
```



### Using the Ensembl Bash Operator

```python
from airflow import DAG
from ensemblslurm.operators.ensembl_bash import EnsemblBashOperator
from datetime import datetime

with DAG(
    'example_ensembl_slurm',
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
) as dag:

    task = EnsemblBashOperator(
        task_id='run_slurm_job',
        bash_command='echo "Running on Slurm"',
    )
```

### Using the @ensemblslurm_task Decorator

The `@ensemblslurm_task` decorator provides a more Pythonic way to run functions as Slurm jobs. Functions execute on the cluster and **return values back to Airflow** for use in downstream tasks:

```python
from airflow import DAG
from ensemblslurm.decorators import ensemblslurm_task
from datetime import datetime

@ensemblslurm_task(
    memory_per_node="4GB",
    time_limit="2H",
)
def process_genome(species: str, genome_id: str) -> dict:
    """Process genome data on Slurm cluster."""
    print(f"Processing {species} genome: {genome_id}")

    # Your processing logic here
    result = {
        "species": species,
        "genome_id": genome_id,
        "genes_found": 20000,
        "status": "completed"
    }

    return result

with DAG(
    'genome_processing_dag',
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
) as dag:

    # Call the decorated function like a regular task
    result = process_genome(
        species="homo_sapiens",
        genome_id="GCA_000001405.29"
    )
```

#### Decorator Parameters

The `@ensemblslurm_task` decorator accepts all parameters from `EnsemblBashOperator`:

- `memory_per_node`: Memory allocation (e.g., "2GB", "512MB")
- `time_limit`: Time limit for the job (e.g., "1H", "2D")
- `slurm_conn_id`: Airflow connection with the Slurm user and JWT (see [Slurm credentials](#slurm-credentials-connections))
- `slurm_user`: Slurm username
- `slurm_uri`: Slurm REST API URL
- `job_name`: Custom job name
- `slack_conn_id`: Slack connection for notifications
- `run_defer`: Run in deferred mode (0 or 1)
- `modules`: List of Lua modules to load before execution (e.g., ["python/3.9", "git", "samtools"])

#### Multiple Outputs

Use `multiple_outputs=True` to return a dictionary where each key becomes a separate XCom value:

```python
@ensemblslurm_task(memory_per_node="4GB", multiple_outputs=True)
def analyze_genome(species: str) -> dict:
    return {
        "gene_count": 20000,
        "transcript_count": 50000,
        "protein_count": 18000,
    }

with DAG('analysis_dag', start_date=datetime(2024, 1, 1)) as dag:
    results = analyze_genome(species="homo_sapiens")

    # Access individual outputs
    genes = results["gene_count"]
    transcripts = results["transcript_count"]
```

#### Chaining Tasks

Chain multiple Slurm tasks together:

```python
@ensemblslurm_task(memory_per_node="2GB")
def fetch_data(species: str) -> str:
    return f"/data/{species}/genome.fa"

@ensemblslurm_task(memory_per_node="4GB", time_limit="2H")
def process_data(genome_path: str) -> dict:
    return {"path": genome_path, "status": "processed"}

@ensemblslurm_task(memory_per_node="1GB")
def generate_report(results: dict) -> str:
    return f"/reports/{results['status']}.html"

with DAG('pipeline_dag', start_date=datetime(2024, 1, 1)) as dag:
    genome = fetch_data(species="danio_rerio")
    processed = process_data(genome)
    report = generate_report(processed)
```

### Example Files

The provider includes comprehensive example DAGs:

- **`quickstart_ensemblslurm_task.py`**: Quick start guide with simple examples and best practices
- **`ensemblslurm_task_examples.py`**: Comprehensive examples covering all decorator features
- **`slurm_decorator_example.py`**: Additional decorator usage patterns
- **`slurm_dag.py`**: Traditional operator-based DAG examples

See the `ensemblslurm/example_dags/` directory for all examples.

### Slack Notifications

Use the Ensembl Slack callbacks to receive notifications about task status:

```python
from ensemblslurm.hooks.ensembl_callbacks import task_success_slack_alert, task_failure_slack_alert

task = EnsemblBashOperator(
    task_id='monitored_task',
    bash_command='./my_script.sh',
    on_success_callback=task_success_slack_alert,
    on_failure_callback=task_failure_slack_alert,
)
```

## Development

### Setting up the Development Environment

1. Clone the repository:
   ```bash
   git clone <repository-url>
   cd airflow-providers-ensemblslurm
   ```

2. Install development dependencies:
   ```bash
   pip install -e .
   ```

### Running Tests

Run unit tests using:

```bash
python3 -m unittest discover tests/
```

Or with pytest:

```bash
pytest tests/
```

## Building and Testing

To build the provider package:

1. Install build dependencies:
   ```bash
   python3 -m pip install build
   ```

2. Build the wheel:
   ```bash
   python3 -m build
   ```

3. The wheel file will be available in `dist/*.whl`


## Configuration

The provider requires the following Airflow connections:

- **Ensembl Slurm Connection**: Configure connection details for the Slurm database API
- **Slack Connection** (optional): For Slack notifications
- **Elasticsearch Connection** (optional): For ES logging

## Contributing

Contributions are welcome! Please ensure that:

1. All tests pass
2. Code follows the existing style
3. New features include appropriate tests
4. Documentation is updated accordingly

## License

See the LICENSE file for details.

## Support

For issues and questions, please use the GitHub issue tracker.
