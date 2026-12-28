FROM python:3.14-slim AS builder

ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_PYTHON_DOWNLOADS=never
WORKDIR /build
RUN pip install --no-cache-dir uv

COPY pyproject.toml uv.lock README.md ./
COPY docker/ampere_raw/pyproject.toml docker/ampere_raw/
COPY docker/ampere_generator/pyproject.toml docker/ampere_generator/
COPY docker/ampere_bootstrap/pyproject.toml docker/ampere_bootstrap/README.md docker/ampere_bootstrap/
COPY docker/ampere_bootstrap/model/ docker/ampere_bootstrap/model/

RUN uv sync --locked --package ampere-bootstrap --no-dev --no-editable

FROM python:3.14-slim

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
WORKDIR /app

COPY --from=builder /opt/venv /opt/venv

COPY tools/__init__.py ./tools/
COPY tools/contracts/__init__.py tools/contracts/ampere_contract.py tools/contracts/ampere_tables.json ./tools/contracts/
RUN python -B -c "from ampere_bootstrap.iceberg import definition; from tools.contracts.ampere_contract import load_contract; import ampere_bootstrap.raw_reset; from pyiceberg.io.fsspec import FsspecFileIO; [definition(t) for t in load_contract().tables.values()]"

ENTRYPOINT ["python", "-m", "ampere_bootstrap"]
