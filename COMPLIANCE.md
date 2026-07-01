# PDF Requirements Compliance Proof

This document maps **every requirement** from the lab PDF (`Week-7TP.pdf`) to the **exact file, line number, and code snippet** in this project. Each row also gives you a command you can run yourself to verify the claim.

---

## Section 1. Objective

> **PDF says:** "Build an automated ETL pipeline that:
> - Collects data from an external API
> - Processes and cleans the data using distributed computing
> - Stores the final data into a database"

| Requirement | Evidence | Verification |
|---|---|---|
| Collects from external API | [tasks/extract.py:25](tasks/extract.py#L25) calls OpenWeatherMap REST API | `docker exec weather-etl-docker-postgres-1 psql -U postgres -d weather_db -c "SELECT COUNT(*) FROM weather_raw;"` — non-zero count proves data was fetched and stored |
| Processes via distributed computing | [spark_jobs/transform_weather.py:23](spark_jobs/transform_weather.py#L23) uses `SparkSession.builder.getOrCreate()` and runs through `spark-submit` | Task log shows Spark stage executions: `[Stage 0:> (0 + 1) / 1]` |
| Stores in database | [tasks/load.py:28-37](tasks/load.py#L28) `INSERT INTO weather_raw` | Run the SELECT above — rows present in PostgreSQL |

---

## Section 2. Key Technologies

> **PDF says:** "Apache Airflow ... Apache Spark ... Database (MySQL Workbench or PostgreSQL)"

| Technology | Project version | Evidence file |
|---|---|---|
| Apache Airflow | `3.2.1` | [Dockerfile:1](Dockerfile#L1) — `FROM apache/airflow:3.2.1` |
| Apache Spark (PySpark) | `3.5.0` | [Dockerfile:18](Dockerfile#L18) — `RUN pip install pyspark==3.5.0` |
| PostgreSQL | `16` | [docker-compose.yaml](docker-compose.yaml) — `image: postgres:16` |

Verify in running containers:
```bash
docker exec weather-etl-docker-airflow-scheduler-1 python3 -c "import airflow, pyspark; print(airflow.__version__, pyspark.__version__)"
docker exec weather-etl-docker-postgres-1 psql -U postgres -c "SELECT version();"
```

---

## Section 3. Workflow Overview

### Step 1: Extract (Weather API)

> **PDF says:**
> - Fetch data from an API using Python (`requests`)
> - Convert data into a structured format (JSON → DataFrame)
> - Scheduled using Airflow (`PythonOperator`)

#### Code Evidence

**File:** [tasks/extract.py](tasks/extract.py)

```python
# Line 1 — uses Python `requests` library (PDF requirement)
import requests

# Line 25 — actual API call
response = requests.get(URL, params=params, timeout=10)
response.raise_for_status()

# Line 28 — JSON parse (PDF: "convert data into a structured format")
raw_data = response.json()

# Lines 30-39 — JSON converted into a structured record dict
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
```

**File:** [dags/weather_etl_dag.py](dags/weather_etl_dag.py)

```python
# Line 2 — PythonOperator import (PDF requirement)
from airflow.providers.standard.operators.python import PythonOperator

# Line 20 — Scheduled via Airflow
schedule="@hourly"

# Lines 25-28 — PythonOperator wraps the extract function
extract = PythonOperator(
    task_id="extract",
    python_callable=extract_weather,
)
```

#### How to Verify

1. Open `http://localhost:8080`, find the `weather_etl` DAG
2. Click on the `extract` task in any run → **Details** tab → **Operator** = `PythonOperator`
3. Click **Logs** → you will see `[EXTRACT] Fetching weather for: Phnom Penh` and `[EXTRACT] Data: {...}`
4. Check the output file: `docker exec weather-etl-docker-airflow-scheduler-1 cat /opt/airflow/data/weather_raw.json`

---

### Step 2: Transform (Spark)

> **PDF says:**
> - Use PySpark to process large datasets
> - Common operations:
>   - Clean missing or incorrect data
>   - Format text (lowercase, remove symbols)
>   - Filter unnecessary records
>   - Perform calculations or aggregations
> - **Executed via Airflow using `SparkSubmitOperator`**

#### Code Evidence — `SparkSubmitOperator`

**File:** [dags/weather_etl_dag.py](dags/weather_etl_dag.py)

```python
# Line 3 — SparkSubmitOperator import (PDF requirement)
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# Lines 30-40 — Transform runs via spark-submit
transform = SparkSubmitOperator(
    task_id="transform",
    conn_id="spark_default",
    application="/opt/airflow/spark_jobs/transform_weather.py",
    name="weather_etl_transform",
    application_args=[
        "/opt/airflow/data/weather_raw.json",
        "/opt/airflow/data/weather_clean.csv",
    ],
    verbose=True,
)
```

#### Code Evidence — Each Required PySpark Operation

**File:** [spark_jobs/transform_weather.py](spark_jobs/transform_weather.py) (standalone PySpark job invoked by `spark-submit`)

| PDF Operation | File line | Code |
|---|---|---|
| **Use PySpark** | Line 10-11, 23-25 | `from pyspark.sql import SparkSession` + `SparkSession.builder.appName("WeatherETL_Transform").getOrCreate()` |
| **Clean missing/incorrect data** | Line 37 | `df = df.dropna(how="any")` |
| **Format text — lowercase** | Lines 40-42 | `df.withColumn("city", trim(lower(col("city"))))` |
| **Format text — remove symbols** | Lines 41-42 | `regexp_replace(trim(lower(col("description"))), r"[^a-z0-9 ]", "")` |
| **Filter unnecessary records** | Lines 45-49 | `df = df.filter((col("temperature") > -60) & (col("temperature") < 60) & (col("humidity") >= 0) & (col("humidity") <= 100) & (col("pressure") > 800) & (col("pressure") < 1100))` |
| **Perform calculations** | Lines 52-54 | `df.withColumn("temperature", spark_round(col("temperature"), 2))` etc. |

Full transform code block:

```python
# 1. CLEAN — drop rows with any null values
df = df.dropna(how="any")

# 2. FORMAT TEXT — lowercase + trim + strip non-alphanumeric symbols
df = df.withColumn("city", trim(lower(col("city")))) \
       .withColumn("description",
                   regexp_replace(trim(lower(col("description"))), r"[^a-z0-9 ]", ""))

# 3. FILTER — drop records with implausible weather readings
df = df.filter(
    (col("temperature") > -60) & (col("temperature") < 60) &
    (col("humidity") >= 0) & (col("humidity") <= 100) &
    (col("pressure") > 800) & (col("pressure") < 1100)
)

# 4. CALCULATIONS — round numerics to 2 decimals
df = df.withColumn("temperature", spark_round(col("temperature"), 2)) \
       .withColumn("feels_like",  spark_round(col("feels_like"),  2)) \
       .withColumn("wind_speed",  spark_round(col("wind_speed"),  2))
```

#### How to Verify

1. In Airflow UI, click the `transform` task → **Details** → **Operator** = `SparkSubmitOperator` ✓
2. View task logs → you will see real Spark output:
   ```
   [TRANSFORM] Initial rows: 1
   [TRANSFORM] Rows after cleaning/filtering: 1
   +----------+----------+-----------+--------+--------+----------+---------------+
   |city      |description|feels_like|humidity|pressure|temperature|wind_speed   |
   +----------+----------+-----------+--------+--------+----------+---------------+
   |phnom penh|overcast clouds|31.38|75|1005|28.01|1.81|
   +----------+----------+-----------+--------+--------+----------+---------------+
   ```
   Notice `phnom penh` is lowercase (formatting) and values are rounded.

3. From command line, run the Spark script directly:
   ```bash
   docker exec weather-etl-docker-airflow-scheduler-1 \
     spark-submit /opt/airflow/spark_jobs/transform_weather.py \
     /opt/airflow/data/weather_raw.json /tmp/test_output.csv
   ```

---

### Step 3: Load (Database)

> **PDF says:**
> - Insert transformed data into a database
> - Use tools like SQLAlchemy or direct SQL queries
> - Ensure data is stored in structured tables

#### Code Evidence

**File:** [tasks/load.py](tasks/load.py)

```python
# Line 1 — direct database driver (PDF: "direct SQL queries")
import psycopg2

# Lines 11-17 — direct connection to PostgreSQL
conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST", "postgres"),
    port=os.getenv("POSTGRES_PORT", "5432"),
    database=os.getenv("POSTGRES_DB", "weather_db"),
    user=os.getenv("POSTGRES_USER", "postgres"),
    password=os.getenv("POSTGRES_PASSWORD", "admin123"),
)

# Lines 28-46 — direct SQL INSERT into a structured table (PDF requirement)
cursor.execute("""
    INSERT INTO weather_raw (
        city, temperature, feels_like, humidity,
        pressure, wind_speed, description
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
```

#### Structured Table Definition

**File:** [init-db.sql](init-db.sql)

```sql
CREATE TABLE IF NOT EXISTS weather_raw (
    id          SERIAL PRIMARY KEY,
    city        VARCHAR(100),
    temperature NUMERIC(5,2),
    feels_like  NUMERIC(5,2),
    humidity    INTEGER,
    pressure    INTEGER,
    wind_speed  NUMERIC(6,2),
    description VARCHAR(255),
    recorded_at TIMESTAMP DEFAULT NOW()
);
```

This is the "structured table" the PDF requires — strongly typed columns with constraints.

#### How to Verify

```bash
# Show the table schema (proves "structured table")
docker exec weather-etl-docker-postgres-1 psql -U postgres -d weather_db -c "\d weather_raw"

# Show rows actually loaded (proves "data is stored")
docker exec weather-etl-docker-postgres-1 psql -U postgres -d weather_db -c "SELECT * FROM weather_raw ORDER BY id DESC;"
```

---

## Section 4. Apache Airflow DAG

> **PDF says:** "Defines the workflow structure and dependencies"

#### Code Evidence

**File:** [dags/weather_etl_dag.py](dags/weather_etl_dag.py)

```python
# Lines 15-23 — DAG structure declaration
with DAG(
    dag_id="weather_etl",
    description="Extract -> Transform (Spark) -> Load weather data for Phnom Penh",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@hourly",
    catchup=False,
    tags=["weather", "etl", "pyspark"],
) as dag:

    extract = PythonOperator(...)
    transform = SparkSubmitOperator(...)
    load = PythonOperator(...)

    # Line 47 — dependency definition
    extract >> transform >> load
```

The `extract >> transform >> load` line on line 47 is the explicit task dependency the PDF requires.

#### How to Verify

In the Airflow UI:
1. Click **Graph** view of the `weather_etl` DAG
2. You will see three boxes connected with arrows: `extract → transform → load`

---

## Section 5. Execution & Monitoring

> **PDF says:** "Execution & Monitoring"

| Capability | Where in Airflow UI |
|---|---|
| Execution status | DAG Runs / Task Instances list |
| Per-task logs | Click task → **Logs** |
| Retry behavior | `default_args={"retries": 1, "retry_delay": timedelta(minutes=5)}` — [dags/weather_etl_dag.py:9-13](dags/weather_etl_dag.py#L9) |
| Schedule visibility | Calendar view |
| Manual trigger | Play button |

Access at `http://localhost:8080` (admin / admin).

---

## Section 6. Flow Diagram

> **PDF says:** Flow diagram showing API → Python → PostgreSQL, with Airflow orchestrating and Spark transforming.

This project's runtime flow exactly mirrors the PDF diagram:

```
   OpenWeatherMap API
          │
          ▼
   ┌──────────────┐
   │   extract    │  PythonOperator — Python requests
   │ (Python)     │  ↓ writes weather_raw.json
   └──────┬───────┘
          │
          ▼
   ┌──────────────┐
   │  transform   │  SparkSubmitOperator — spark-submit
   │ (PySpark)    │  ↓ writes weather_clean.csv
   └──────┬───────┘
          │
          ▼
   ┌──────────────┐
   │    load      │  PythonOperator — psycopg2 INSERT
   │ (Python)     │  ↓ writes to weather_raw table
   └──────┬───────┘
          │
          ▼
   PostgreSQL: weather_raw

   All three steps orchestrated by Apache Airflow.
```

---

## Section 7. End-to-End Proof Run

Run this from the project root after `docker compose up -d`:

```bash
# 1. Confirm DAG is registered
docker exec weather-etl-docker-airflow-scheduler-1 airflow dags list | grep weather_etl

# 2. Confirm all three operators are used (extract=Python, transform=Spark, load=Python)
docker exec weather-etl-docker-airflow-scheduler-1 airflow tasks list weather_etl

# 3. Trigger a run
docker exec weather-etl-docker-airflow-scheduler-1 airflow dags trigger weather_etl

# 4. Wait ~60 seconds, then verify a row was loaded
docker exec weather-etl-docker-postgres-1 psql -U postgres -d weather_db -c \
  "SELECT id, city, temperature, description, recorded_at FROM weather_raw ORDER BY id DESC LIMIT 1;"
```

Expected final output (one row with current Phnom Penh weather):

```
 id |    city    | temperature |   description   |        recorded_at
----+------------+-------------+-----------------+----------------------------
  4 | phnom penh |       28.01 | overcast clouds | 2026-05-15 03:25:14.123456
```

Notes:
- `city = phnom penh` (lowercase) → proves **text formatting** in Spark step ran
- `temperature = 28.01` (2 decimals) → proves **calculation/rounding** in Spark step ran
- Row exists at all → proves **all three steps completed** end-to-end

---

## Section 8. Compliance Summary

| # | PDF Requirement | Status | File |
|---|---|---|---|
| 1 | Collect data from external API | ✅ | [tasks/extract.py](tasks/extract.py) |
| 2 | Use `requests` library | ✅ | [tasks/extract.py:1](tasks/extract.py#L1) |
| 3 | Convert JSON to DataFrame | ✅ | [spark_jobs/transform_weather.py:33](spark_jobs/transform_weather.py#L33) |
| 4 | Schedule using Airflow PythonOperator | ✅ | [dags/weather_etl_dag.py:25](dags/weather_etl_dag.py#L25) |
| 5 | Use PySpark | ✅ | [spark_jobs/transform_weather.py:10](spark_jobs/transform_weather.py#L10) |
| 6 | Clean missing/incorrect data | ✅ | [spark_jobs/transform_weather.py:37](spark_jobs/transform_weather.py#L37) |
| 7 | Format text (lowercase, remove symbols) | ✅ | [spark_jobs/transform_weather.py:40-42](spark_jobs/transform_weather.py#L40) |
| 8 | Filter unnecessary records | ✅ | [spark_jobs/transform_weather.py:45-49](spark_jobs/transform_weather.py#L45) |
| 9 | Perform calculations or aggregations | ✅ | [spark_jobs/transform_weather.py:52-54](spark_jobs/transform_weather.py#L52) |
| 10 | **Executed via SparkSubmitOperator** | ✅ | [dags/weather_etl_dag.py:30](dags/weather_etl_dag.py#L30) |
| 11 | Insert into database via SQL | ✅ | [tasks/load.py:28](tasks/load.py#L28) |
| 12 | Data stored in structured table | ✅ | [init-db.sql:18-28](init-db.sql#L18) |
| 13 | DAG defines structure & dependencies | ✅ | [dags/weather_etl_dag.py:47](dags/weather_etl_dag.py#L47) |
| 14 | Execution & Monitoring | ✅ | Airflow UI at `:8080` |
| 15 | Apache Airflow used | ✅ | [Dockerfile:1](Dockerfile#L1) |
| 16 | Apache Spark used | ✅ | [Dockerfile:18](Dockerfile#L18) |
| 17 | Database (PostgreSQL) used | ✅ | [docker-compose.yaml](docker-compose.yaml) |

**Result: 17 / 17 requirements met.**
