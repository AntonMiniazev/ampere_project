FROM python:3.14-slim AS builder

ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_PYTHON_DOWNLOADS=never
WORKDIR /build

RUN pip install --no-cache-dir uv

COPY pyproject.toml uv.lock README.md ./
COPY docker/ampere_raw/pyproject.toml docker/ampere_raw/
COPY docker/ampere_bootstrap/pyproject.toml docker/ampere_bootstrap/
COPY docker/ampere_generator/pyproject.toml docker/ampere_generator/README.md docker/ampere_generator/
COPY docker/ampere_generator/model/ docker/ampere_generator/model/

RUN uv sync --locked --package ampere-generator --no-dev --no-editable

FROM python:3.14-slim

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
WORKDIR /app

COPY --from=builder /opt/venv /opt/venv

ENTRYPOINT ["python", "-m", "ampere_generator"]
