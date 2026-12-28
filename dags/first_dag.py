from airflow.sdk import dag, task


@dag(schedule=None, catchup=False)
def first_dag():

    @task
    def get_numbers():
        return [10, 20, 30]

    @task
    def add_numbers(numbers):
        total = sum(numbers)
        print(f"The total is {total}")

    add_numbers(get_numbers())


first_dag()