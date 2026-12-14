FROM apache/airflow:3.1.0-python3.12

USER airflow

RUN pip install --no-cache-dir \
    requests==2.34.2 \
    pandas==3.1.2 \
    numpy==2.5.5 \
    pyarrow==26.0.1 \
    redshift-connector==2.1.8 \
    python-dotenv==1.2.4