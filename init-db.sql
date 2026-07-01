-- Create airflow user for Airflow metadata DB
CREATE USER airflow WITH PASSWORD 'airflow';

-- Grant airflow user access to the airflow database
GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow;

-- PostgreSQL 15+ revoked CREATE on public schema from PUBLIC by default.
-- Transfer ownership and grant schema-level privileges so airflow can run db migrate.
GRANT ALL ON SCHEMA public TO airflow;
ALTER SCHEMA public OWNER TO airflow;

-- Create our weather database
CREATE DATABASE weather_db OWNER postgres;

-- Connect to weather_db and create table
\c weather_db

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