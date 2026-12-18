FROM apache/airflow:2.9.1

USER root

# curl calls the internal allowlisted Spark job runner.
RUN apt-get update -q && \
    apt-get install -y -q curl && \
    rm -rf /var/lib/apt/lists/*

USER airflow
