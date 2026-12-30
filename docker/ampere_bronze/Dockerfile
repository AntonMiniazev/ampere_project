# Build context is the repository root. Spark supplies the entrypoint and Python API.
FROM apache/spark:4.1.4

USER root
COPY --from=ghcr.io/astral-sh/uv:0.13.0 /uv /bin/uv
ENV HOME=/tmp \
    PYTHONUNBUFFERED=1 \
    UV_PYTHON_INSTALL_DIR=/opt/ampere-python \
    PYSPARK_PYTHON=/opt/ampere-venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/ampere-venv/bin/python \
    PATH="/opt/ampere-venv/bin:${PATH}" \
    PYTHONPATH=/opt/spark/app:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.9-src.zip

RUN uv venv --python 3.14 /opt/ampere-venv \
    && uv pip install --no-cache --python "$PYSPARK_PYTHON" 'psycopg[binary]==3.3.6'

# The SparkApplication mounts the Iceberg and S3A JARs from ivy-cache.
WORKDIR /opt/spark/app
COPY tools/__init__.py ./tools/
COPY tools/contracts/__init__.py tools/contracts/ampere_contract.py tools/contracts/ampere_tables.json ./tools/contracts/
COPY tools/contracts/spark_conformance.py tools/contracts/publications.py ./tools/contracts/
COPY docker/ampere_bronze/*.py ./ampere_bronze/
COPY docker/ampere_bronze_spark_streaming/*.py ./ampere_bronze_spark_streaming/

USER 185
RUN python -B -m ampere_bronze.main --help \
    && python -B -c "import pyspark; from tools.contracts.ampere_contract import load_contract; assert pyspark.__version__ == '4.1.4'; assert len(load_contract().layer_tables('ampere_bronze')) == 16"
