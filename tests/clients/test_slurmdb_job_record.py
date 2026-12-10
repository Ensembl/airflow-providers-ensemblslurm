"""Slurm job ids wrap round, so slurmdb can return several jobs for one id; use this job's record."""
from types import SimpleNamespace
from unittest import mock

from ensemblslurm.clients.ensembl_slurmdb_api.ensembl_slurm_client import (
    EnsemblSlurmRestClient,
    select_job_record,
)

OURS = "mvp_microbes_processing_track_dump_load_34_9"
JUNE_2026 = 1_781_000_000
DEC_2026 = 1_796_000_000


def record(job_id, name, state, submission):
    return SimpleNamespace(
        job_id=job_id,
        name=name,
        state=SimpleNamespace(current=[state], reason="None"),
        time=SimpleNamespace(submission=submission),
        exit_code=None,
    )


def test_single_record_with_our_name_is_used():
    only = record(51353842, OURS, "RUNNING", DEC_2026)
    assert select_job_record([only], 51353842, OURS) is only


def test_only_the_old_job_with_our_id_means_not_found_yet():
    """Just after submission our job may not be in accounting; the June job must not stand in for it."""
    june = record(51353842, "mvp_microbes_processing_blast_db_30_7", "COMPLETED", JUNE_2026)

    assert select_job_record([june], 51353842, OURS) is None


def test_single_record_without_name_is_used():
    only = record(51353842, "anything", "RUNNING", DEC_2026)
    assert select_job_record([only], 51353842) is only


def test_reused_id_uses_our_record_not_the_old_completed_one():
    """Job 51353842 (34_9): the June 2026 job with the same id came first and was COMPLETED."""
    june = record(51353842, "mvp_microbes_processing_blast_db_30_7", "COMPLETED", JUNE_2026)
    ours = record(51353842, OURS, "RUNNING", DEC_2026)

    assert select_job_record([june, ours], 51353842, OURS) is ours


def test_status_is_unknown_while_only_the_old_job_is_in_accounting():
    """The 15-second false success: the trigger's first poll saw only the June job's COMPLETED record."""
    client = mock.Mock(spec=EnsemblSlurmRestClient)
    client.get_job_properties_from_slurmdb.return_value = SimpleNamespace(jobs=[
        record(51353842, "mvp_microbes_processing_blast_db_30_7", "COMPLETED", JUNE_2026),
    ])

    status = EnsemblSlurmRestClient.get_job_status_from_slurmdb(client, 51353842, max_retries=1, job_name=OURS)

    assert status.status == "UNKNOWN"
    assert status.reason == "JOB_NOT_FOUND"


def test_name_wins_over_submit_time():
    ours = record(51353842, OURS, "RUNNING", JUNE_2026)
    newer_other = record(51353842, "someone_else", "COMPLETED", DEC_2026)

    assert select_job_record([ours, newer_other], 51353842, OURS) is ours


def test_without_name_the_latest_submission_wins():
    old = record(51353842, "a", "COMPLETED", JUNE_2026)
    new = record(51353842, "b", "RUNNING", DEC_2026)

    assert select_job_record([old, new], 51353842) is new


def test_records_for_other_job_ids_are_ignored():
    wrong_id = record(999, OURS, "COMPLETED", DEC_2026 + 1)
    ours = record(51353842, OURS, "FAILED", DEC_2026)

    assert select_job_record([wrong_id, ours], 51353842, OURS) is ours


def test_wrapped_submission_numbers_are_compared():
    """slurmrestd v0.0.40+ may wrap numbers as {set, number}."""
    old = record(1, "x", "COMPLETED", SimpleNamespace(set=True, number=JUNE_2026))
    new = record(1, "x", "RUNNING", SimpleNamespace(set=True, number=DEC_2026))

    assert select_job_record([old, new], 1) is new


def test_status_comes_from_our_record():
    client = mock.Mock(spec=EnsemblSlurmRestClient)
    client.get_job_properties_from_slurmdb.return_value = SimpleNamespace(jobs=[
        record(51353842, "mvp_microbes_processing_blast_db_30_7", "COMPLETED", JUNE_2026),
        record(51353842, OURS, "RUNNING", DEC_2026),
    ])

    status = EnsemblSlurmRestClient.get_job_status_from_slurmdb(client, 51353842, max_retries=1, job_name=OURS)

    assert status.status == "RUNNING"
