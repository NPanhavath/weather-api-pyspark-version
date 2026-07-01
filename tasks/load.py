import psycopg2
import csv
import os

DATA_DIR = os.getenv("DATA_DIR", "/opt/airflow/data")


def load_weather(**kwargs):
    print("[LOAD] Starting load to PostgreSQL...")

    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        database=os.getenv("POSTGRES_DB", "weather_db"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", "admin123"),
    )

    cursor = conn.cursor()

    input_path = os.path.join(DATA_DIR, "weather_clean.csv")

    with open(input_path, "r") as f:
        reader = csv.DictReader(f)
        rows_inserted = 0

        for row in reader:
            cursor.execute("""
                INSERT INTO weather_raw (
                    city,
                    temperature,
                    feels_like,
                    humidity,
                    pressure,
                    wind_speed,
                    description
                ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (
                row["city"],
                float(row["temperature"]),
                float(row["feels_like"]),
                int(row["humidity"]),
                int(row["pressure"]),
                float(row["wind_speed"]),
                row["description"],
            ))
            rows_inserted += 1

    conn.commit()
    cursor.close()
    conn.close()

    print(f"[LOAD] Successfully inserted {rows_inserted} row(s) into weather_raw")
    return rows_inserted


if __name__ == "__main__":
    load_weather()