FROM apache/airflow:3.1.6-python3.12

RUN pip install --no-cache-dir "apache-airflow==3.1.6" requests==2.32.5 psycopg2-binary==2.9.11 \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.1.6/constraints-3.12.txt"

COPY requirements.txt /tmp/dbt-requirements.txt
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt
