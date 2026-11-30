FROM apache/airflow:3.4.0-python3.11
USER airflow
COPY --chown=airflow:0 pyproject.toml README.md /opt/apr/
COPY --chown=airflow:0 src /opt/apr/src
RUN pip install --no-cache-dir apache-airflow-providers-cncf-kubernetes apache-airflow-providers-standard \
    "mlflow-skinny[databricks]>=3.1" /opt/apr
COPY --chown=airflow:0 dags /opt/airflow/dags
