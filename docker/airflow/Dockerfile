# Airflow image with the complaintradar package installed.
# Versions are pinned and every pip install uses Airflow's official constraints file,
# so our dependencies can never silently upgrade Airflow's own.
ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.12
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION
ARG PYTHON_VERSION
ENV CONSTRAINTS_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

COPY --chown=airflow:root pyproject.toml README.md LICENSE /opt/complaintradar/
COPY --chown=airflow:root src /opt/complaintradar/src
COPY --chown=airflow:root seeds /opt/complaintradar/seeds

RUN pip install --no-cache-dir \
        "apache-airflow==${AIRFLOW_VERSION}" \
        "/opt/complaintradar[summary]" \
        --constraint "${CONSTRAINTS_URL}"
