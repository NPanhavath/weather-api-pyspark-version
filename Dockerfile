FROM apache/airflow:3.2.1

USER root

RUN apt-get update && \
    apt-get install -y openjdk-17-jdk libpq-dev gcc && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

USER airflow

# PySpark is a standalone runtime (not an Airflow dependency), pin freely
RUN pip install --no-cache-dir pyspark==3.5.0

# Install the Airflow Spark provider using the OFFICIAL constraints file
# for Airflow 3.2.1 + Python 3.13. This prevents the provider from pulling
# in transitive deps that downgrade airflow-core or SQLAlchemy.
ARG AIRFLOW_VERSION=3.2.1
ARG PYTHON_VERSION=3.13
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    apache-airflow-providers-apache-spark
