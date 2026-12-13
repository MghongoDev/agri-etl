FROM apache/airflow:2.10.4-python3.11

# pipeline package + DAG; agri_etl installed into the image's Python
COPY --chown=airflow:root pyproject.toml /tmp/pkg/pyproject.toml
COPY --chown=airflow:root agri_etl /tmp/pkg/agri_etl
COPY --chown=airflow:root dags /opt/airflow/dags
RUN cd /tmp/pkg && pip install --no-cache-dir .

WORKDIR /opt/airflow
