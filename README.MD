docker network inspect airflow-intro_default


docker stop airflow-intro-redis-1 airflow-intro-flower-1 airflow-intro-airflow-worker-2-1
docker rm airflow-intro-redis-1 airflow-intro-flower-1 airflow-intro-airflow-worker-2-1


Muốn chạy flower thì chạy lệnh 
docker-compose up -d flower

Còn bình thường sẽ chạy docker-compose up -d