"""Airflow import/structure checks, separate from scheduler-run evidence."""
import os

import pytest

pytestmark = pytest.mark.integration


def test_dag_import_and_dependencies():
    pytest.importorskip("airflow")
    from airflow.models.dagbag import DagBag
    bag = DagBag(dag_folder=os.path.join(os.environ.get("POC_ROOT", "."), "dags"), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    dag = bag.dags.get("poc_no_data_handling")
    assert dag is not None
    assert len(dag.tasks) == 56
    assert dag.max_active_runs == 1
    assert dag.schedule is None
    for source, entities in {"motorkux": ["customer", "sales", "vehicle"], "astranet": ["dealer", "inventory", "transaction"]}.items():
        for entity in entities:
            prefix = f"{source}.{entity}"
            finish = dag.get_task(f"{prefix}.finish")
            assert finish.trigger_rule == "none_failed_min_one_success"
            assert finish.upstream_task_ids == {f"{prefix}.cleanup", f"{prefix}.no_data"}
            assert dag.get_task(f"{prefix}.prepare_check").downstream_task_ids == {f"{prefix}.run_checker"}
            assert dag.get_task(f"{prefix}.run_checker").downstream_task_ids == {f"{prefix}.read_result"}
            assert dag.get_task(f"{prefix}.read_result").downstream_task_ids == {f"{prefix}.branch"}
            assert dag.get_task(f"{prefix}.branch").downstream_task_ids == {f"{prefix}.transform", f"{prefix}.no_data"}
    assert dag.get_task("end").trigger_rule == "all_success"
