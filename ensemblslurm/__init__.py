__version__ = "1.0.0"

# Airflow picks up specific metadata fields it needs for certain features.
def get_provider_info():
    return {
        "package-name": "airflow-providers-ensemblslurm",
        "name": "EnsemblSlurm",
        "description": "Submit Job Via Slurm Rest API",
        "operators": [
            {"integration-name": "EnsemblSlurmBash", "python-modules": ["ensemblslurm.operators.ensembl_bash"]},
            {"integration-name": "EnsemblSlurmHive", "python-modules": ["ensemblslurm.operators.hive"]},
            {"integration-name": "EnsemblSlurmNextFlow", "python-modules": ["ensemblslurm.operators.nextflow"]},

        ],
        "triggers": [
            {"integration-name": "EnsemblSlurmBash", "python-modules": ["ensemblslurm.triggers.slurm_job"]},
        ],
        "hooks": [
            {"integration-name": "EnsemblSlurmBash", "python-modules": ["ensemblslurm.hooks.slurm"]},
        ],
        "connection-types": [
            {"connection-type": "slurm", "hook-class-name": "ensemblslurm.hooks.slurm.SlurmHook"},
        ],
        "plugins": [
            {"name": "ensemblslurm_auth", "plugin-class": "ensemblslurm.auth.connection_request.EnsemblSlurmAuthPlugin"},
        ],
        "task-decorators": [
            {"class-name": "ensemblslurm.decorators.slurm.ensemblslurm_task", "name": "ensemblslurm"}
        ],
    }

