"""
Per-user Slurm connections in the Airflow UI and API.

- fab_auth_manager.EnsemblFabAuthManager: a FAB auth manager where a non-admin user sees and manages
  only their own Slurm connection, slurm_jwt_<username>.
- connection_request: an API middleware that tells the auth manager which connection id a
  "create connection" request is for (Airflow passes it only in the request body).

Enable with:  AIRFLOW__CORE__AUTH_MANAGER=ensemblslurm.auth.fab_auth_manager.EnsemblFabAuthManager
"""
