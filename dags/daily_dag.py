#import of libraries
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.http.operators.http import HttpOperator
from datetime import datetime, timedelta
from datetime import timezone
import requests
from usgs_etl.incremental_process import run_incremental_etl


#define connection id of db with Airflow
POSTGRES_CONN_ID = "seismic_db_postgre"
#define connection id of discord with Airflow
DISCORD_CONN_ID = "discord_webhook"

    
def get_last_updated_date():

    vm_hook= PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    vm_conn=vm_hook.get_conn()
    vm_cursor=vm_conn.cursor()

    vm_cursor.execute("SELECT MAX(updated) FROM events_fct;")
    
    date=vm_cursor.fetchone()[0]
    datetm = date.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    vm_cursor.close()
    vm_conn.close()

    url="https://earthquake.usgs.gov/fdsnws/event/1/query"
    params ={
        "format":"geojson",
		"updatedafter":datetm,
		"limit":19000, #highest limit 20000
		"orderby":"time-asc",
		"offset":1,
		"eventtype":"earthquake",
		"nodata":404}
    
    response = requests.get(url,params=params)
    if response.status_code != 200:
        raise ValueError(f"USGS API failure:{response.status_code}")
    
    print(f"{response.status_code}:Connection successful! Data returned.")


def count_nrows():

    vm_hook=PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    vm_conn=vm_hook.get_conn()
    vm_cursor=vm_conn.cursor()

    vm_cursor.execute("SELECT reltuples::bigint FROM pg_class WHERE relname='events_fct';")

    nrows=vm_cursor.fetchone()[0]

    print(f"The total number of rows in the events_fct table after the last run is: {nrows}")

    vm_cursor.close()
    vm_conn.close()

with DAG(
    dag_id="incremental_earthquake_load",
    start_date=datetime(2026,1,1),
    schedule='00 00 * * *',
    catchup=False,
    tags=["usgs","earthquake","earthquakes"],
    default_args={'retries': 3,
                  'retry_delay': timedelta(minutes=5)}
) as dag:

    check_db_connection_task = SQLExecuteQueryOperator(
        task_id = "check_db_connection_task",
        conn_id=POSTGRES_CONN_ID,
        sql="SELECT 1;",
        )
    
    discord_notification_db_connection_task=HttpOperator(
        task_id="discord_notification_db_connection_task",
        http_conn_id=DISCORD_CONN_ID,
        endpoint="/1425111497175994379/F0jGwX0D2yiGe_e9Fjy2ZQRPI0PYmBhnimGF7sJUwInuajr45W16MnHNWpB5y5rDYTYT",
        method="POST",
        headers={"Content-Type":"application/json"},
        data='{"content":"🚨 Database connection check failed"}',
        trigger_rule=TriggerRule.ONE_FAILED,
        )
    
    check_usgs_api_connection=PythonOperator(
        task_id="check_usgs_api_connection",
        python_callable=get_last_updated_date,
    )

    discord_notification_api_connection_task=HttpOperator(
        task_id="discord_notification_api_connection_task",
        http_conn_id=DISCORD_CONN_ID,
        endpoint="/1425111497175994379/F0jGwX0D2yiGe_e9Fjy2ZQRPI0PYmBhnimGF7sJUwInuajr45W16MnHNWpB5y5rDYTYT",
        method="POST",
        headers={"Content-Type":"application/json"},
        data='{"content":"🚨 USGS API connection check failed"}',
        trigger_rule=TriggerRule.ONE_FAILED,
        )
    
    incremental_load_task=PythonOperator(
        task_id="incremental_load_task",
        python_callable=run_incremental_etl,
    )

    count_number_of_events_fct = PythonOperator (
        task_id="count_number_of_events_fct",
        python_callable=count_nrows,
        
    )

    #Main path to success
    check_db_connection_task >> check_usgs_api_connection >> incremental_load_task >> count_number_of_events_fct


    #failure notifications
    check_db_connection_task >> discord_notification_db_connection_task

    check_usgs_api_connection >> discord_notification_api_connection_task