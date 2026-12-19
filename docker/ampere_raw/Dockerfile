# Build from the repository root. SparkApplication uses the inherited Spark entrypoint
# and mainApplicationFile: local:///opt/spark/app/ampere_raw/main.py
FROM apache/spark:4.1.0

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
    && uv pip install --no-cache --python "$PYSPARK_PYTHON" pyspark==4.1.0 pyyaml==6.0.4

# Put connectors on both driver and executor classpaths without runtime downloads.
ADD --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.13/4.1.0/spark-sql-kafka-0-10_2.13-4.1.0.jar /opt/spark/jars/
ADD --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.1.0/spark-token-provider-kafka-0-10_2.13-4.1.0.jar /opt/spark/jars/
ADD --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar /opt/spark/jars/
ADD --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/commons/commons-pool2/2.12.1/commons-pool2-2.12.1.jar /opt/spark/jars/
ADD --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar /opt/spark/jars/
ADD --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.4.2/hadoop-aws-3.4.2.jar /opt/spark/jars/
ADD --chmod=0644 https://repo.maven.apache.org/maven2/software/amazon/awssdk/bundle/2.29.52/bundle-2.29.52.jar /opt/spark/jars/
ADD --chmod=0644 https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar /opt/spark/jars/

WORKDIR /opt/spark/app
COPY tools/__init__.py ./tools/
COPY tools/contracts/__init__.py tools/contracts/ampere_contract.py tools/contracts/ampere_tables.json ./tools/contracts/
COPY docker/ampere_raw/*.py ./ampere_raw/
COPY docker/ampere_raw/configs/__init__.py docker/ampere_raw/configs/default.yaml ./ampere_raw/configs/

USER 185
RUN python -B -c "import ampere_raw.main, ampere_raw.contracts, pyspark; \
    from ampere_raw.config import load_config; \
    from tools.contracts.ampere_contract import load_contract; \
    assert pyspark.__version__ == '4.1.0'; \
    load_config(); load_contract().table('ampere_raw', 'delivery_tracking')"
