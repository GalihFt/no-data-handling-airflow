"""Definisi alur PoC: konfigurasi, pola entity, lalu daftar source/entity."""
import logging

import pendulum

from airflow.sdk import DAG, TaskGroup
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator

from scripts.check_protocol import prepare_check, validate_result, choose_branch
# Adapter PoC saja; produksi mengganti ini dengan transport SSH.
from simulation.remote_client import RemoteClient

LOG = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 1. KONFIGURASI DAG
# ---------------------------------------------------------------------------
args = {"retries": 0}

dag = DAG(
    dag_id="poc_no_data_handling",
    description="Prepare, run checker server, read JSON, dan branch per entity",
    default_args=args,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    start_date=pendulum.datetime(2025, 1, 1, tz="Asia/Jakarta"),
    tags=["poc", "branching", "no-data-handling"],
)


# ---------------------------------------------------------------------------
# 2. FUNGSI TASK - terlihat langsung di file DAG
# Tahap 2 tetap scripts/server_checker.py pada server sumber.
# ---------------------------------------------------------------------------
def check_and_branch(source, entity, group_id, ti, run_id, dag, **_):
    # Semua tahap check menjadi satu task; UUID baru pada setiap eksekusi/retry.
    prepared = prepare_check(source, entity, run_id, dag.dag_id)
    ti.xcom_push(key="check_attempt", value=prepared)
    LOG.info("[1 PREPARE] %s", prepared)

    # TAHAP 2: server_checker.py pada server memeriksa CSV dan menulis JSON.
    # TAHAP 3: panggil checker melalui adapter SIMULASI SSH.
    client = RemoteClient()
    LOG.info("[3 RUN SERVER] attempt=%s", prepared["attempt_id"])
    client.command("run_checker", {"prepared": prepared})

    # TAHAP 4: baca exact JSON dan validasi identity sebelum dipakai.
    response = client.command("read_result", {"prepared": prepared})
    result = validate_result(response["raw_json"], prepared)
    ti.xcom_push(key="check_result", value=result)
    LOG.info("[4 READ + VALIDATE] status=%s history=%s reason=%s",
             result["status"], prepared["result_file"], result["reason"])

    # TAHAP 5: return branch ID, bukan dataset.
    branch = choose_branch(result, group_id)
    LOG.info("[5 BRANCH] %s", branch)
    return branch


def process_task(source, entity, group_id, ti, run_id, **_):
    result = ti.xcom_pull(task_ids=f"{group_id}.check_data", key="check_result")
    return RemoteClient().command("transform", {"source": source, "entity": entity,
        "metadata": result["metadata"], "run_id": run_id})


def save_task(source, entity, group_id, ti, run_id, **_):
    return RemoteClient().command("save_to_l1", {"source": source, "entity": entity,
        "metadata": ti.xcom_pull(task_ids=f"{group_id}.transform"), "run_id": run_id})


def cleanup_task(source, entity, group_id, ti, run_id, **_):
    return RemoteClient().command("cleanup", {"source": source, "entity": entity,
        "metadata": ti.xcom_pull(task_ids=f"{group_id}.save_to_l1"), "run_id": run_id})


def no_data_task(source, entity, group_id, ti, run_id, **_):
    result = ti.xcom_pull(task_ids=f"{group_id}.check_data", key="check_result")
    LOG.info("run_id=%s source=%s entity=%s status=NO_DATA reason=%s action=skip_processing",
             run_id, source, entity, result["reason"])


# ---------------------------------------------------------------------------
# 3. POLA SATU ENTITY — didefinisikan sekali, dipakai oleh enam entity
# Fungsi task di atas. Checker server: scripts/server_checker.py.
# ---------------------------------------------------------------------------
def create_entity_pipeline(source, entity):
    with TaskGroup(group_id=entity) as group:
        kwargs = {"source": source, "entity": entity, "group_id": group.group_id}

        # Satu task untuk prepare -> run checker -> read/validate -> branch.
        check = BranchPythonOperator(
            task_id="check_data", python_callable=check_and_branch, op_kwargs=kwargs,
        )
        no_data = PythonOperator(
            task_id="no_data", python_callable=no_data_task, op_kwargs=kwargs,
        )

        # PEMROSESAN DATA — terpisah dari tugas checker dan branching.
        transform = PythonOperator(
            task_id="transform", python_callable=process_task, op_kwargs=kwargs,
        )
        save = PythonOperator(
            task_id="save_to_l1", python_callable=save_task, op_kwargs=kwargs,
        )
        cleanup = PythonOperator(
            task_id="cleanup", python_callable=cleanup_task, op_kwargs=kwargs,
        )
        finish = EmptyOperator(
            task_id="finish", trigger_rule="none_failed_min_one_success",
        )

        # FLOW ENTITY
        check >> [transform, no_data]
        transform >> save >> cleanup >> finish
        no_data >> finish

    return group


# ---------------------------------------------------------------------------
# 4. SOURCE DAN ENTITY — tetap eksplisit, tanpa for loop
# ---------------------------------------------------------------------------
with dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end", trigger_rule="all_success")

    with TaskGroup(group_id="motorkux") as motorkux:
        customer = create_entity_pipeline(source="motorkux", entity="customer")
        sales = create_entity_pipeline(source="motorkux", entity="sales")
        vehicle = create_entity_pipeline(source="motorkux", entity="vehicle")

    with TaskGroup(group_id="astranet") as astranet:
        dealer = create_entity_pipeline(source="astranet", entity="dealer")
        inventory = create_entity_pipeline(source="astranet", entity="inventory")
        transaction = create_entity_pipeline(source="astranet", entity="transaction")

    # FLOW UTAMA — source dan entity dapat berjalan paralel.
    start >> [motorkux, astranet] >> end
