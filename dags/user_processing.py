from airflow.decorators import dag,task
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk.bases.sensor import PokeReturnValue
from datetime import datetime
from airflow.sdk.definitions.decorators import condition
from airflow.providers.postgres.hooks.postgres import PostgresHook

@dag(
    dag_id="user_processing",
    start_date=datetime(2025,8,26),
    schedule="@daily",
    catchup=False
)

def user_processing():
    create_table = SQLExecuteQueryOperator(
        task_id='create_table',
        conn_id='postgres_conn',
        sql='''
            CREATE TABLE IF NOT EXISTS users (
                id SERIAL PRIMARY KEY,
                firstname VARCHAR(255),
                lastname VARCHAR(255),
                email VARCHAR(255),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        ''',
    )
    
    @task.sensor(poke_interval= 30,timeout = 300)
    def is_api_available() -> PokeReturnValue:
        import requests
        response = requests.get('https://raw.githubusercontent.com/marclamberti/datasets/refs/heads/main/fakeuser.json')
        print(response.status_code)
        if response.status_code == 200:
            condition = True
            fake_user = response.json()
        else:
            condition = False
            fake_user = None  
        return PokeReturnValue(is_done=condition, xcom_value=fake_user)
    # is_api_available()

    @task
    def extract_user(fake_user):
    # import requests
    # response = requests.get('https://raw.githubusercontent.com/marclamberti/datasets/refs/heads/main/fakeuser.json')
    # fake_user = response.json()
        return{
            # "id":fake_user["id"],
            "firstname":fake_user["personalInfo"]["firstName"],
            "lastname":fake_user["personalInfo"]["lastName"],
            "email":fake_user["personalInfo"]["email"]
        }


    @task
    def process_user(user_info):
        import csv
        from datetime import datetime 
        # user_info = {
        #     "id": "1123",
        #     "firstname": "Marclam", 
        #     "lastname": "Amberti",
        #     "email": "marclam@example.com"
        # }

        user_info['created_at'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

        with open('/tmp/user_info.csv', 'w', newline='') as csvfile:
            fieldnames = ['firstname', 'lastname', 'email', 'created_at']
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)

            writer.writeheader()
            writer.writerow(user_info)
        return user_info

    @task 
    def store_user(): 
        hook = PostgresHook(postgres_conn_id='postgres_conn')
        hook.copy_expert(
            sql="COPY users (firstname, lastname, email, created_at) FROM STDIN WITH CSV HEADER",
            filename='/tmp/user_info.csv',
        )

     # Pipeline
    api_ready = is_api_available()
    extracted = extract_user(api_ready)
    processed = process_user(extracted)

    create_table >> api_ready >> extracted >> processed >> store_user()
user_processing()
