import json

from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv

load_dotenv()
w = WorkspaceClient()

DB = "workspace.default"
QUERIES = {
    "quality_results": f"""SELECT * FROM {DB}.quality_results
        ORDER BY checked_at DESC LIMIT 5""",
    "rejected_rows": f"SELECT * FROM {DB}.silver_weather_rejected LIMIT 20",
    "incomplete_days": f"""SELECT city, to_date(weather_time) AS date, count(*) AS hours
        FROM {DB}.silver_weather GROUP BY ALL HAVING count(*) <> 24 LIMIT 20""",
    "unusual_days": f"""WITH daily AS (
            SELECT city, to_date(weather_time) AS date, source_file,
                   avg(temperature_c) AS day_temp
            FROM {DB}.silver_weather GROUP BY ALL),
        normal AS (
            SELECT city, month(weather_time) AS month, avg(temperature_c) AS normal_temp
            FROM {DB}.silver_weather GROUP BY ALL)
        SELECT d.*, n.normal_temp FROM daily d JOIN normal n
        ON d.city = n.city AND month(d.date) = n.month
        WHERE abs(d.day_temp - n.normal_temp) > 20 LIMIT 20""",
}


def check_databricks(query_name: str) -> str:
    """Run one read-only Databricks check. query_name must be one of:
    quality_results, rejected_rows, incomplete_days, unusual_days."""
    print(f"  [tool] check_databricks({query_name})")
    if query_name not in QUERIES:
        return f"Unknown query. Choose from: {list(QUERIES)}"

    warehouse = next(iter(w.warehouses.list()))
    response = w.statement_execution.execute_statement(
        warehouse_id=warehouse.id,
        statement=QUERIES[query_name],
        wait_timeout="50s",
    )
    state = response.status.state.value
    if state != "SUCCEEDED":
        return f"Query did not finish: {state} {response.status.error or ''}"

    columns = [c.name for c in response.manifest.schema.columns]
    rows = response.result.data_array or []
    return json.dumps([dict(zip(columns, row)) for row in rows], indent=2)


if __name__ == "__main__":
    for name in QUERIES:
        print(check_databricks(name))