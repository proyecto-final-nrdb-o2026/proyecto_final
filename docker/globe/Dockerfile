FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/venv UV_COMPILE_BYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

# Solo las dependencias base (pymongo, python-dotenv); el servidor usa la biblioteca estándar.
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-default-groups --no-install-project

COPY viz/globe_server.py viz/
COPY viz/static/index.html viz/static/
RUN useradd --uid 1000 --create-home firms
USER firms

EXPOSE 8090
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["/opt/venv/bin/python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8090/api/health', timeout=4)"]
ENTRYPOINT ["/opt/venv/bin/python", "viz/globe_server.py"]
