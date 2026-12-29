import time
from pathlib import Path

import pandas as pd
import requests

FOLDER = Path("data/history")
CITIES = {
    "Cork": (51.90, -8.47),
    "Dublin": (53.35, -6.26),
    "Galway": (53.27, -9.05),
    "Limerick": (52.66, -8.63),
    "Belfast": (54.60, -5.93),
    "London": (51.51, -0.13),
    "Paris": (48.86, 2.35),
    "Madrid": (40.42, -3.70),
    "Berlin": (52.52, 13.41),
    "Rome": (41.90, 12.50),
}

FOLDER.mkdir(parents=True, exist_ok=True)

for city, (lat, lon) in CITIES.items():
    path = FOLDER / f"{city}.csv"
    if path.exists():
        print(f"{city}: already downloaded")
        continue

    response = requests.get(
        "https://archive-api.open-meteo.com/v1/archive",
        params={
            "latitude": lat,
            "longitude": lon,
            "start_date": "2021-01-01",
            "end_date": "2025-12-31",
            "hourly": "temperature_2m,precipitation",
        },
        timeout=120,
    )
    response.raise_for_status()

    df = pd.DataFrame(response.json()["hourly"])
    df.insert(0, "city", city)
    df.to_csv(path, index=False)
    print(f"{city}: {len(df)} rows")
    time.sleep(20)