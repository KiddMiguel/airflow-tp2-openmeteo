from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

from airflow.decorators import dag, task


OPEN_METEO_BASE_URL = os.getenv("OPEN_METEO_BASE_URL", "https://api.open-meteo.com/v1/forecast")
RAW_DATA_DIR = Path(os.getenv("RAW_DATA_DIR", "/opt/airflow/data/raw"))
PREPARED_DATA_DIR = Path(os.getenv("PREPARED_DATA_DIR", "/opt/airflow/data/prepared"))
TARGET_CITIES = [
    {"name": "Paris", "latitude": 48.8566, "longitude": 2.3522},
    {"name": "Lyon", "latitude": 45.7640, "longitude": 4.8357},
    {"name": "Marseille", "latitude": 43.2965, "longitude": 5.3698},
]


def build_open_meteo_url(latitude: float, longitude: float) -> str:
    query_params = urlencode(
        {
            "latitude": latitude,
            "longitude": longitude,
            "current": "temperature_2m,relative_humidity_2m,wind_speed_10m",
            "timezone": "Europe/Paris",
        }
    )
    return f"{OPEN_METEO_BASE_URL}?{query_params}"


@dag(
    dag_id="open_meteo_ingestion",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["tp", "open-meteo", "ingestion"],
)
def open_meteo_ingestion_dag():
    @task(task_id="fetch_open_meteo_raw_data")
    def fetch_open_meteo_raw_data() -> str:
        RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)

        collected_payload = {
            "fetched_at": datetime.utcnow().isoformat(timespec="seconds") + "Z",
            "source": "open-meteo",
            "cities": [],
        }

        for city in TARGET_CITIES:
            city_name = city["name"]
            url = build_open_meteo_url(city["latitude"], city["longitude"])

            try:
                with urlopen(url, timeout=30) as response:
                    city_payload = json.loads(response.read().decode("utf-8"))
            except (HTTPError, URLError) as exc:
                raise RuntimeError(f"Open-Meteo call failed for {city_name}: {exc}") from exc

            collected_payload["cities"].append(
                {
                    "city": city_name,
                    "requested_coordinates": {
                        "latitude": city["latitude"],
                        "longitude": city["longitude"],
                    },
                    "api_response": city_payload,
                }
            )

        execution_label = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
        output_path = RAW_DATA_DIR / f"open_meteo_raw_{execution_label}.json"
        output_path.write_text(
            json.dumps(collected_payload, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )

        return str(output_path)

    @task(task_id="prepare_weather_data")
    def prepare_weather_data(raw_file_path: str) -> str:
        PREPARED_DATA_DIR.mkdir(parents=True, exist_ok=True)

        raw_payload = json.loads(Path(raw_file_path).read_text(encoding="utf-8"))
        prepared_rows = []

        for city_entry in raw_payload["cities"]:
            api_response = city_entry["api_response"]
            current_weather = api_response.get("current", {})
            current_units = api_response.get("current_units", {})

            prepared_rows.append(
                {
                    "city": city_entry["city"],
                    "requested_latitude": city_entry["requested_coordinates"]["latitude"],
                    "requested_longitude": city_entry["requested_coordinates"]["longitude"],
                    "weather_time": current_weather.get("time"),
                    "temperature_2m": current_weather.get("temperature_2m"),
                    "temperature_unit": current_units.get("temperature_2m"),
                    "relative_humidity_2m": current_weather.get("relative_humidity_2m"),
                    "relative_humidity_unit": current_units.get("relative_humidity_2m"),
                    "wind_speed_10m": current_weather.get("wind_speed_10m"),
                    "wind_speed_unit": current_units.get("wind_speed_10m"),
                }
            )

        prepared_payload = {
            "prepared_at": datetime.utcnow().isoformat(timespec="seconds") + "Z",
            "source_raw_file": raw_file_path,
            "selected_fields": [
                "city",
                "requested_latitude",
                "requested_longitude",
                "weather_time",
                "temperature_2m",
                "temperature_unit",
                "relative_humidity_2m",
                "relative_humidity_unit",
                "wind_speed_10m",
                "wind_speed_unit",
            ],
            "rows": prepared_rows,
        }

        execution_label = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
        output_path = PREPARED_DATA_DIR / f"open_meteo_prepared_{execution_label}.json"
        output_path.write_text(
            json.dumps(prepared_payload, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )

        return str(output_path)

    raw_file_path = fetch_open_meteo_raw_data()
    prepare_weather_data(raw_file_path)


open_meteo_ingestion = open_meteo_ingestion_dag()
