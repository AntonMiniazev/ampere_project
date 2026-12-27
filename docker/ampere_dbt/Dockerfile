FROM python:3.14-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    DBT_PROJECT_DIR=/app/project \
    BUDGET_DAILY_CSV_PATH=/app/budget_parameters_daily.csv \
    DUCKDB_EXTENSION_DIRECTORY=/app/duckdb_extensions

WORKDIR /app
COPY docker/ampere_dbt/requirements.txt /tmp/requirements.txt
RUN python -m pip install -r /tmp/requirements.txt \
    && dbc install --level system 'duckdb=1.5.6'

COPY tools/__init__.py /app/tools/__init__.py
COPY tools/contracts/__init__.py tools/contracts/ampere_contract.py tools/contracts/publications.py tools/contracts/duckdb_conformance.py tools/contracts/ampere_tables.json /app/tools/contracts/
COPY docker/ampere_dbt/ /app/

ENTRYPOINT ["python", "/app/run.py"]
