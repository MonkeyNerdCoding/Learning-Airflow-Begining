from airflow.sdk import asset, Asset, Context
@asset(
    name="user",
    uri = 'https://randomuser.me/api/',
    schedule = "@daily",
)

def user(self): 
    import requests 
    response = requests.get(self.uri) 
    user = response.json() 
    return user


@asset.multi(
    schedule=user,
    outlets=[
        Asset(name="user_location"),
        Asset(name="user_login"),
    ]
)

def user_info(user: Asset, context: Context) -> list[dict[str, str]]:
    user_data = context['ti'].xcom_pull(
        dag_id=user.name,
        task_ids=user.name,
        include_prior_dates=True
    )
    return [
        user_data['results'][0]['location'],
        user_data['results'][0]['login']
    ]

# # Giải thích code
# # user: Asset: tham chiếu đến asset user ở trên.
# # context: Context: context runtime của Airflow (bao gồm TaskInstance ti, execution_date, ...).
# def user_location(user: Asset, context: Context) -> dict[str, str]:
#     user_data = context['ti'].xcom_pull(
#         dag_id=user.name,
#         task_ids=user.name,
#         include_prior_dates=True
#     )
#     return user_data['results'][0]['location']

# # Trong mỗi DAG, có nhiều task (ví dụ: extract, transform, load).
# # Mỗi task có một task_id.
# # Khi bạn dùng @asset(name="user") → Airflow tạo ra một task có task_id = "user".
# # Nên ở đây, bạn đang bảo: hãy lấy XCom từ task có tên "user".

# @asset(
#     schedule=user
# )

# def user_login(user: Asset, context: Context) -> dict[str, str]:
#     user_data = context['ti'].xcom_pull(
#         dag_id=user.name,
#         task_ids=user.name,
#         include_prior_dates=True
#     )
#     return user_data['results'][0]['login']
