import json

import pandas as pd
import requests
from datetime import timedelta
from airflow.sdk import dag, task
from failure_report import save_failure_report

DATA = "/opt/airflow/data"
CITIES = {
    "Cork": (51.90, -8.47),
    "Dublin": (53.35, -6.26),
    "Galway": (53.27, -9.05),
}


@dag(
    schedule="@daily",
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=10),
        "on_failure_callback": save_failure_report,
    },
)
def weather_pipeline():

    @task
    def extract():
        results = {}
        for city, (lat, lon) in CITIES.items():
            response = requests.get(
                "https://api.open-meteo.com/v1/forecast",
                params={
                    "latitude": lat,
                    "longitude": lon,
                    "hourly": "temperature_2m,precipitation",
                    "past_days": 7,
                    "forecast_days": 1,
                },
                timeout=30,
            )
            response.raise_for_status()
            results[city] = response.json()["hourly"]

        path = f"{DATA}/raw_weather.json"
        with open(path, "w") as f:
            json.dump(results, f)
        return path

    @task
    def transform(raw_path):
        with open(raw_path) as f:
            raw = json.load(f)

        frames = []
        for city, hourly in raw.items():
            frames.append(pd.DataFrame({
                "city": city,
                "date": [t[:10] for t in hourly["time"]],
                "temperature": hourly["temperature_2m"],
                "rain_mm": hourly["precipitation"],
            }))

        daily = pd.concat(frames).groupby(["city", "date"], as_index=False).agg(
            avg_temperature=("temperature", "mean"),
            total_rain_mm=("rain_mm", "sum"),
        )
        path = f"{DATA}/daily_weather.csv"
        daily.to_csv(path, index=False)
        return path

    @task
    def check(csv_path):
        df = pd.read_csv(csv_path)
        if df.empty:
            raise ValueError("No rows found in daily_weather.csv")
        print(f"Check passed: {len(df)} rows")

    check(transform(extract()))


weather_pipeline()