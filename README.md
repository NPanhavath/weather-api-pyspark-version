# Weather ETL Pipeline — Airflow + PySpark + PostgreSQL (Dockerized)

An automated ETL pipeline that fetches weather data from OpenWeatherMap, transforms it with PySpark, and loads it into PostgreSQL. The entire workflow is orchestrated by Apache Airflow, runs on an hourly schedule, and is fully containerized with Docker Compose.

---

## 1. Architecture

```
                ┌─────────────────── Apache Airflow ───────────────────┐
                │                                                       │
   OpenWeather  │   ┌─────────┐   ┌─────────────┐   ┌──────────┐        │   PostgreSQL
   API ────────►│──►│ extract │──►│  transform  │──►│   load   │────────│──► weather_raw
                │   │ (Python)│   │   (Spark)   │   │ (Python) │        │
                │   └─────────┘   └─────────────┘   └──────────┘        │
                │   PythonOperator  SparkSubmitOp.   PythonOperator     │
                └───────────────────────────────────────────────────────┘
```

| Step | Operator | What it does |
|---|---|---|
| `extract` | `PythonOperator` | Calls OpenWeatherMap API → writes `data/weather_raw.json` |
| `transform` | `SparkSubmitOperator` | Runs `spark-submit` on a standalone PySpark script (clean / format / filter / calculate) → writes `data/weather_clean.csv` |
| `load` | `PythonOperator` | Reads CSV → INSERT into PostgreSQL `weather_raw` table |

---

## 2. Tech Stack

| Layer | Technology | Version |
|---|---|---|
| Orchestration | Apache Airflow | 3.2.1 |
| Distributed processing | Apache Spark (PySpark) | 3.5.0 |
| Database | PostgreSQL | 16 |
| Java runtime (for Spark) | OpenJDK | 17 |
| Python | Python | 3.13 |
| Containerization | Docker Compose | latest |

---

## 3. Project Structure

```
weather-etl-docker/
├── Dockerfile                     # Custom Airflow image (Java + PySpark + Spark provider)
├── docker-compose.yaml            # postgres + airflow services
├── .env                           # API keys, DB credentials, Airflow secrets
├── init-db.sql                    # Creates airflow user, weather_db, weather_raw table
├── README.md
├── dags/
│   └── weather_etl_dag.py         # DAG: extract >> transform >> load
├── tasks/
│   ├── __init__.py
│   ├── extract.py                 # Python: fetch API
│   └── load.py                    # Python: insert into PostgreSQL
├── spark_jobs/
│   └── transform_weather.py       # Standalone PySpark script (spark-submit)
├── data/                          # Runtime data (JSON + CSV between tasks)
├── logs/                          # Airflow task logs
└── plugins/                       # (Empty placeholder for Airflow plugins)
```

---

## 4. Prerequisites

1. **Docker Desktop** installed and running
2. An **OpenWeatherMap API key** (free tier works): https://openweathermap.org/api
3. At least **6 GB RAM** allocated to Docker (Spark + Airflow need it)

---

## 5. Setup

### 5.1 Clone / copy the project

```bash
cd path/to/weather-etl-docker
```

### 5.2 Create the `.env` file

Create a file named `.env` in the project root:

```ini
# --- OpenWeatherMap ---
OPENWEATHER_API_KEY=<your_api_key_here>
WEATHER_CITY=Phnom Penh

# --- PostgreSQL ---
POSTGRES_USER=postgres
POSTGRES_PASSWORD=admin123
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
POSTGRES_DB=weather_db

# --- Airflow ---
AIRFLOW__CORE__EXECUTOR=LocalExecutor
AIRFLOW__CORE__FERNET_KEY=ZmDfcTF7_60GrrY167zsiPd67pEvs0aGOv2oasOM1Pg=
AIRFLOW__CORE__LOAD_EXAMPLES=False
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@postgres:5432/airflow
AIRFLOW__WEBSERVER__SECRET_KEY=supersecretkey
_AIRFLOW_WWW_USER_USERNAME=admin
_AIRFLOW_WWW_USER_PASSWORD=admin
```

> Replace `<your_api_key_here>` with your real OpenWeatherMap key.

> To generate your own Fernet key, run:
> `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`

### 5.3 Build the images and start

```bash
docker compose up --build -d
```

First build takes ~2 minutes (PySpark + provider download).

### 5.4 Verify everything is healthy

```bash
docker compose ps
```

Expected:

```
postgres              Up (healthy)
airflow-init          Exited (0)           <-- migration ran, this is correct
airflow-apiserver     Up (healthy)
airflow-scheduler     Up
airflow-dag-processor Up
```

---

## 6. Run the Pipeline

1. Open `http://localhost:8080`
2. Log in with `admin` / `admin`
3. Find the **`weather_etl`** DAG, toggle it **ON** (unpause)
4. Click ▶ **Trigger DAG** for a manual run, or wait for the next hourly run
5. Watch the three tasks: `extract` → `transform` → `load` should all turn green

---

## 7. Verify Data in PostgreSQL

### Option A — From the command line

```bash
docker exec weather-etl-docker-postgres-1 psql -U postgres -d weather_db -c "SELECT * FROM weather_raw ORDER BY id DESC LIMIT 5;"
```

### Option B — With pgAdmin

Connect with:

| Field | Value |
|---|---|
| Host | `localhost` |
| Port | `5433` (not 5432 — mapped to 5433 on the host) |
| Database | `weather_db` |
| Username | `postgres` |
| Password | `admin123` |

Navigate to: `Servers → Weather ETL → weather_db → Schemas → public → Tables → weather_raw → View/Edit Data`

---

## 8. Database Schema

`init-db.sql` creates the following on first startup:

**Airflow metadata database (`airflow`)** — used by Airflow internally
- User `airflow` is owner of the `public` schema (required for PostgreSQL 15+)

**Application database (`weather_db`)** — the data warehouse
- Table `weather_raw`:

```sql
CREATE TABLE weather_raw (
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

---

## 9. Spark Transformations Applied (Step 2 of the lab)

The standalone PySpark script `spark_jobs/transform_weather.py` performs the four required operations:

| Operation | PySpark API |
|---|---|
| **Clean** missing/null data | `df.dropna(how="any")` |
| **Format text** (lowercase, strip symbols) | `lower()`, `trim()`, `regexp_replace()` |
| **Filter** unnecessary records | `df.filter(...)` with validity checks on temperature, humidity, pressure |
| **Calculate** | `spark_round(col, 2)` rounds numerics to 2 decimals |

The script is invoked via `spark-submit` by Airflow's `SparkSubmitOperator` — not as embedded Python code — fully matching the lab specification.

---

## 10. Schedule

The DAG runs **every hour** (`schedule="@hourly"`) and inserts 1 row per run. To change frequency, edit line 20 of `dags/weather_etl_dag.py`:

```python
schedule="@hourly"          # every hour
# schedule="*/15 * * * *"   # every 15 minutes
# schedule="@daily"         # once per day
```

---

## 11. Stopping the Stack

```bash
# Stop containers, keep the database
docker compose down

# Stop containers AND wipe the database (full reset)
docker compose down -v
```

---

## 12. Airflow 3.x Configuration Notes (important!)

This project includes several non-obvious environment variables that are required for Airflow 3.x. They live in `docker-compose.yaml` under `x-airflow-common.environment`:

| Variable | Why it's needed |
|---|---|
| `AIRFLOW__CORE__AUTH_MANAGER` = `airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager` | Tells Airflow 3.x to use FAB for auth, so the `_AIRFLOW_WWW_USER_*` admin bootstrap actually creates the admin user |
| `AIRFLOW__API__BASE_URL` = `http://localhost:8080` | Public URL the browser sees — used by the login redirect flow |
| `AIRFLOW__CORE__EXECUTION_API_SERVER_URL` = `http://airflow-apiserver:8080/execution/` | Internal Docker-network URL the task SDK uses to call back to the api-server; cannot be `localhost:8080` because the task runs inside the scheduler container |
| `AIRFLOW__API_AUTH__JWT_SECRET` = `${AIRFLOW__WEBSERVER__SECRET_KEY}` | Shared secret so JWT tokens minted by the scheduler are accepted by the api-server (without this, every container generates its own random secret and tasks fail with `Signature verification failed`) |
| `AIRFLOW_CONN_SPARK_DEFAULT` = `spark://local` | Registers the `spark_default` connection used by `SparkSubmitOperator`, pointing to local Spark mode |

The `airflow` user is also explicitly granted ownership of the `public` schema in `init-db.sql`:

```sql
GRANT ALL ON SCHEMA public TO airflow;
ALTER SCHEMA public OWNER TO airflow;
```

This is required because **PostgreSQL 15+ revoked the default `CREATE` permission on the public schema** — without it, `airflow db migrate` fails with `permission denied for schema public`.

---

## 13. Dockerfile Notes

The Spark provider is installed using Airflow's **official constraints file**:

```dockerfile
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.2.1/constraints-3.13.txt" \
    apache-airflow-providers-apache-spark
```

This is essential — without the constraints file, the provider's transitive dependencies (`pyspark-client`) can force-downgrade Airflow itself (e.g., to 3.0.6), breaking the database migration.

PySpark 3.5.0 is installed separately because it's a standalone runtime, not an Airflow dependency.

---

## 14. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `permission denied for schema public` during `airflow db migrate` | PostgreSQL 15+ default permissions | Already handled in `init-db.sql`. If you see this, you likely did `docker compose up` without the schema grants — wipe with `docker compose down -v` and retry |
| `Command 'airflow webserver' has been removed. Please use 'airflow api-server'` | Using old Airflow 2.x command in 3.x | Already fixed — `docker-compose.yaml` uses `api-server` |
| Tasks fail with `httpx.ConnectError: [Errno 111] Connection refused` | Task SDK can't reach api-server | Already fixed — see `AIRFLOW__CORE__EXECUTION_API_SERVER_URL` above |
| `JWT token is not valid: Signature verification failed` | Scheduler and api-server have different JWT secrets | Already fixed — see `AIRFLOW__API_AUTH__JWT_SECRET` above |
| Port 8080 already in use | Old container or other service holding it | `docker rm -f weather-etl-docker-airflow-webserver-1` then `docker compose up -d --remove-orphans` |
| Airflow downgraded to 3.0.x during build | Spark provider pulled incompatible transitive deps | Already fixed — Dockerfile uses constraints file |

---

## 15. Credits / References

- [Apache Airflow 3.2 Documentation](https://airflow.apache.org/docs/apache-airflow/3.2.1/)
- [Airflow Spark Provider](https://airflow.apache.org/docs/apache-airflow-providers-apache-spark/stable/index.html)
- [OpenWeatherMap API](https://openweathermap.org/current)
- [PySpark Documentation](https://spark.apache.org/docs/3.5.0/api/python/index.html)
