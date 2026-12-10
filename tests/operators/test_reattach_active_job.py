"""A task re-attaches only to a still-active job with its name; anything else means a new submission."""
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from ensemblslurm.operators.ensembl_bash import SlurmJobService

NAME = "mvp_microbes_processing_track_dump_load_34_9"


def job(job_id, state, submit, name=NAME):
    return SimpleNamespace(job_id=job_id, name=name, job_state=state, submit_time=submit)


def service(*jobs):
    client = Mock()
    client.get_all_job_properties.return_value = list(jobs)
    return SlurmJobService(client, 30), client


@pytest.mark.parametrize("state", [["PENDING"], ["RUNNING"], ["SUSPENDED"], "RUNNING", ["PENDING", "REQUEUED"]])
def test_reattaches_to_active_job(state):
    svc, _ = service(job(101, state, 10))

    assert svc.get_job_status_and_id_by_name(NAME) == (101, state[0] if isinstance(state, list) else state)


@pytest.mark.parametrize(
    "state",
    ["COMPLETED", "FAILED", "CANCELLED", "TIMEOUT", "OUT_OF_MEMORY", "NODE_FAIL", "PREEMPTED", "BOOT_FAIL", "DEADLINE"],
)
def test_finished_job_is_not_reattached(state):
    """OUT_OF_MEMORY, NODE_FAIL, PREEMPTED... used to be treated as active and re-attached to."""
    svc, _ = service(job(101, [state], 10))

    assert svc.get_job_status_and_id_by_name(NAME) is None


def test_running_job_wins_over_finished_one_listed_first():
    """Previously the first match was used, so a finished job listed first led to a duplicate submission."""
    svc, _ = service(job(100, ["FAILED"], 5), job(101, ["RUNNING"], 10))

    assert svc.get_job_status_and_id_by_name(NAME) == (101, "RUNNING")


def test_newest_of_several_active_jobs():
    svc, _ = service(job(100, ["RUNNING"], 5), job(102, ["PENDING"], 20), job(101, ["RUNNING"], 10))

    assert svc.get_job_status_and_id_by_name(NAME) == (102, "PENDING")


def test_wrapped_submit_time_numbers():
    svc, _ = service(
        job(100, ["RUNNING"], SimpleNamespace(set=True, number=5)),
        job(101, ["RUNNING"], SimpleNamespace(set=True, number=10)),
    )

    assert svc.get_job_status_and_id_by_name(NAME) == (101, "RUNNING")


def test_other_names_are_ignored():
    svc, _ = service(job(100, ["RUNNING"], 5, name=f"{NAME}-child"), job(101, ["RUNNING"], 5, name="other"))

    assert svc.get_job_status_and_id_by_name(NAME) is None


def test_state_comes_from_the_listing_without_a_per_id_lookup():
    """Per-id lookups can hit an older job with the same (wrapped) id."""
    svc, client = service(job(101, ["RUNNING"], 10))

    svc.get_job_status_and_id_by_name(NAME)

    client.get_status.assert_not_called()
    client.get_job_properties_from_slurmdb.assert_not_called()
