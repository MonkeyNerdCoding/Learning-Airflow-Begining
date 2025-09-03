from airflow.sdk import dag,task
from time import sleep

@dag
def celery_dag():

    @task(queue='high_cpu')
    def a():
        sleep(5)
    @task(queue='high_cpu')
    def b():
        sleep(5)
    @task
    def c():
        sleep(5)
    @task
    def d():
        sleep(5)
    # I want a then b and c then d
    a() >> [b(), c()] >> d()
celery_dag()