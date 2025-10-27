FROM apache/airflow:2.10.2
USER root
ENV PIP_NO_CACHE_DIR=1
COPY requirements.txt /opt/airflow/requirements.txt
RUN pip install --no-cache-dir -r /opt/airflow/requirements.txt
USER airflow
