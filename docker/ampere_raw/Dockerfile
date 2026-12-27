# Build from the repository root. SparkApplication uses the inherited Spark entrypoint
# and mainApplicationFile: local:///opt/spark/app/ampere_raw/main.py
FROM apache/spark:4.1.4

USER root
COPY --from=ghcr.io/astral-sh/uv:0.13.0 /uv /bin/uv
ENV HOME=/tmp \
    PYTHONUNBUFFERED=1 \
    UV_PYTHON_INSTALL_DIR=/opt/ampere-python \
    PYSPARK_PYTHON=/opt/ampere-venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/ampere-venv/bin/python \
    PATH="/opt/ampere-venv/bin:${PATH}" \
    PYTHONPATH=/opt/spark/app

RUN uv venv --python 3.14 /opt/ampere-venv \
    && uv pip install --no-cache --python "$PYSPARK_PYTHON" pyyaml==6.0.4

# spark-submit provides PySpark and Py4J. Both roles mount shared-jars from ivy-cache.
WORKDIR /opt/spark/app
COPY docker/ampere_raw/logging/hadoop.properties ./logging/
ENV LOG4J_CONFIGURATION_FILE=classpath:org/apache/spark/log4j2-defaults.properties,file:///opt/spark/app/logging/hadoop.properties

COPY tools/__init__.py ./tools/
COPY tools/contracts/__init__.py tools/contracts/ampere_contract.py tools/contracts/ampere_tables.json ./tools/contracts/
COPY tools/contracts/spark_conformance.py ./tools/contracts/
COPY docker/spark/connect_client/app/iceberg_housekeeping_connect.py docker/spark/connect_client/app/iceberg_maintenance.py ./
COPY docker/ampere_raw/*.py ./ampere_raw/
COPY docker/ampere_raw/configs/__init__.py docker/ampere_raw/configs/default.yaml ./ampere_raw/configs/

USER 185
RUN PYTHONPATH="$PYTHONPATH:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.9-src.zip" python -B -c "import iceberg_maintenance, ampere_raw.main, ampere_raw.contracts, pyspark; \
    from ampere_raw.config import load_config; \
    from tools.contracts.ampere_contract import load_contract; \
    assert pyspark.__version__ == '4.1.4'; \
    load_config(); load_contract().table('ampere_raw', 'delivery_tracking')"
