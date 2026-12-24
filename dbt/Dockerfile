FROM python:3.12-slim

WORKDIR /app

# Instalar Git dentro del contenedor
RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

# Instalar versiones estables de dbt
RUN pip install --no-cache-dir \
    "dbt-core==1.11.2" \
    "dbt-redshift==1.11.2" \
    "flask==3.1.1"

CMD ["dbt", "--version"]