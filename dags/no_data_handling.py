"""Only orchestration is performed during DAG parsing."""
import pendulum
from airflow.sdk import DAG, TaskGroup
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
from scripts.transformation import branch_decision, transform, save_to_l1, cleanup, no_data

def process_task(source, entity, group_id, ti, run_id, **_):
    return transform(source, entity, ti.xcom_pull(task_ids=f"{group_id}.check_data", key="availability"), run_id)


def save_task(source, entity, group_id, ti, run_id, **_):
    return save_to_l1(source, entity, ti.xcom_pull(task_ids=f"{group_id}.transform"), run_id)


def cleanup_task(source, entity, group_id, ti, run_id, **_):
    cleanup(source, entity, ti.xcom_pull(task_ids=f"{group_id}.save_to_l1"), run_id)


def no_data_task(source, entity, group_id, ti, run_id, **_):
    no_data(source, entity, ti.xcom_pull(task_ids=f"{group_id}.check_data", key="availability"), run_id)


def entity_pipeline(source, entity):
    with TaskGroup(group_id=entity) as group:
        kwargs = {"source": source, "entity": entity, "group_id": group.group_id}
        check = BranchPythonOperator(task_id="check_data", python_callable=branch_decision, op_kwargs=kwargs)
        processing = PythonOperator(task_id="transform", python_callable=process_task, op_kwargs=kwargs)
        save = PythonOperator(task_id="save_to_l1", python_callable=save_task, op_kwargs=kwargs)
        clean = PythonOperator(task_id="cleanup", python_callable=cleanup_task, op_kwargs=kwargs)
        empty = PythonOperator(task_id="no_data", python_callable=no_data_task, op_kwargs=kwargs)
        finish = EmptyOperator(task_id="finish", trigger_rule="none_failed_min_one_success")
        check >> [processing, empty]
        processing >> save >> clean >> finish
        empty >> finish
    return group


with DAG(dag_id="poc_no_data_handling", schedule=None, catchup=False, max_active_runs=1,
         start_date=pendulum.datetime(2025, 1, 1, tz="Asia/Jakarta"),
         default_args={"retries": 0}, tags=["poc", "branching", "no-data-handling"]) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end", trigger_rule="all_success")

    # Setiap pemanggilan membuat pipeline untuk satu file staging.
    with TaskGroup(group_id="motorkux") as motorkux:
        customer_pipeline = entity_pipeline(source="motorkux", entity="customer")
        sales_pipeline = entity_pipeline(source="motorkux", entity="sales")
        vehicle_pipeline = entity_pipeline(source="motorkux", entity="vehicle")

    with TaskGroup(group_id="astranet") as astranet:
        dealer_pipeline = entity_pipeline(source="astranet", entity="dealer")
        inventory_pipeline = entity_pipeline(source="astranet", entity="inventory")
        transaction_pipeline = entity_pipeline(source="astranet", entity="transaction")

    # Kedua source group dan entity di dalamnya dapat berjalan paralel.
    # End menunggu seluruh entity selesai dengan sukses.
    start >> [motorkux, astranet] >> end
