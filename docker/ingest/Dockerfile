FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/venv UV_COMPILE_BYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

# Solo las dependencias base del consumidor (sin grupos analysis/spark).
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-default-groups --no-install-project

COPY etl/actual.py etl/
RUN useradd --uid 1000 --create-home firms && mkdir -p data/raw/firms/actual && chown -R firms /app/data
USER firms

ENTRYPOINT ["/opt/venv/bin/python", "etl/actual.py"]
