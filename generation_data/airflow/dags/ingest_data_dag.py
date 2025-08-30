from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

# تعريف الـ DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
}

with DAG(
    dag_id='ingest_data_dag',
    default_args=default_args,
    description='DAG to run 4 data ingestion scripts',
    schedule_interval=None,   # Manual trigger
    start_date=datetime(2025, 8, 29),
    catchup=False,
) as dag:

    run_customer = BashOperator(
        task_id='run_customer_topic',
        bash_command='python /opt/airflow/produce_data/customer_topic.py'
    )

    run_orders = BashOperator(
        task_id='run_orders_topic',
        bash_command='python /opt/airflow/produce_data/orders_topic.py'
    )

    run_products = BashOperator(
        task_id='run_products_topic',
        bash_command='python /opt/airflow/produce_data/products_topic.py'
    )

    run_payments = BashOperator(
        task_id='run_payments_topic',
        bash_command='python /opt/airflow/produce_data/payments_topic.py'
    )

    # ترتيب التنفيذ
    run_customer >> run_orders >> run_products >> run_payments
