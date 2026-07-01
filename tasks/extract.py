import requests
import json
import os
from datetime import datetime, timezone, timedelta

API_KEY = os.getenv("OPENWEATHER_API_KEY")
CITY    = os.getenv("WEATHER_CITY", "Phnom Penh")
URL     = "https://api.openweathermap.org/data/2.5/weather"

DATA_DIR        = os.getenv("DATA_DIR", "/opt/airflow/data")
RAW_OUTPUT_PATH = os.path.join(DATA_DIR, "weather_raw.json")

PHNOM_PENH_TZ = timezone(timedelta(hours=7))


def extract_weather(**kwargs):
    print(f"[EXTRACT] Fetching weather for: {CITY}")

    params = {
        "q":     CITY,
        "appid": API_KEY,
        "units": "metric",
    }

    response = requests.get(URL, params=params, timeout=10)
    response.raise_for_status()

    raw_data = response.json()

    record = {
        "city":         raw_data["name"],
        "temperature":  raw_data["main"]["temp"],
        "feels_like":   raw_data["main"]["feels_like"],
        "humidity":     raw_data["main"]["humidity"],
        "pressure":     raw_data["main"]["pressure"],
        "wind_speed":   raw_data["wind"]["speed"],
        "description":  raw_data["weather"][0]["description"],
        "extracted_at": datetime.now(PHNOM_PENH_TZ).isoformat(),
    }

    os.makedirs(DATA_DIR, exist_ok=True)
    with open(RAW_OUTPUT_PATH, "w") as f:
        json.dump(record, f, indent=2)

    print(f"[EXTRACT] Saved to: {RAW_OUTPUT_PATH}")
    print(f"[EXTRACT] Data: {record}")
    return RAW_OUTPUT_PATH


if __name__ == "__main__":
    extract_weather()