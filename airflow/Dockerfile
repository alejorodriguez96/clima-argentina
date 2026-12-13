FROM apache/airflow:3.1.0-python3.12

USER airflow

RUN pip install --no-cache-dir \
    requests \
    pandas \
    pyarrow \
    redshift-connector \
    python-dotenv