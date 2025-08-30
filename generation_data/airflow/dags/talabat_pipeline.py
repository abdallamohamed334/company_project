from airflow import DAG
from airflow.operators.bash import BashOperator  # type: ignore
from datetime import datetime

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 8, 26),
    "depends_on_past": False,
    "retries": 1
}

with DAG(
    dag_id="talabat_pipeline",
    default_args=default_args,
    description="Pipeline لتوليد بيانات طلبات (customers, orders, payments, tracking)",
    schedule_interval="@daily",
    catchup=False,
    tags=["talabat", "data_engineering"],
) as dag:

    generate_customers = BashOperator(
        task_id="generate_customers",
        bash_command="python /opt/airflow/scripts/customers_gen.py /opt/airflow/output/customers.json"
    )

    generate_orders = BashOperator(
        task_id="generate_orders",
        bash_command="python /opt/airflow/scripts/orders_gen.py /opt/airflow/output/orders.json"
    )

    generate_payments = BashOperator(
        task_id="generate_payments",
        bash_command="python /opt/airflow/scripts/payments_gen.py /opt/airflow/output/payments.json"
    )

    generate_tracking = BashOperator(
        task_id="generate_tracking",
        bash_command="python /opt/airflow/scripts/tracking_gen.py /opt/airflow/output/tracking.json"
    )
    run_customer = BashOperator(
        task_id='run_customer_topic',
        bash_command='python /opt/airflow/produce_data/customer_topic.py'
    )

    run_orders = BashOperator(
        task_id='run_orders_topic',
        bash_command='python /opt/airflow/produce_data/order_topic_prod.py'
    )

    run_products = BashOperator(
        task_id='run_products_topic',
        bash_command='python /opt/airflow/produce_data/tracking_topic_prod.py'
    )

    run_payments = BashOperator(
        task_id='run_payments_topic',
        bash_command='python /opt/airflow/produce_data/payment_topic_prod.py'
    )

    # ترتيب التنفيذ: كل مهمة بعد الأخرى
    

    # dependencies
    generate_customers >> generate_orders >> generate_payments >> generate_tracking >> run_customer >> run_orders >> run_products >> run_payments
    
    
