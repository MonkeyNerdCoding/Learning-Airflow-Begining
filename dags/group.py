from airflow.sdk import dag, task, task_group
from datetime import datetime
from airflow.decorators import task_group,dag,task

@dag(
    schedule="@daily",
    start_date=datetime(2025,8,25),
    catchup=False,
)
def group():
    @task
    def a():
        print("a")

    @task_group
    def group_task():
        @task
        def task_1():
            print("task 1")
        @task
        def task_2():
            print("task 2")
        task_1()
        task_2()

    a() >> group_task()

group()