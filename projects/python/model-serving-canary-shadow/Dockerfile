# syntax=docker/dockerfile:1
# Build stage: install the runtime dependencies into a virtualenv and bake the demo
# models (v1 production, v2 candidate) into a local file registry. The local registry
# makes `docker run` work with no database; with DATABASE_URL set the gateway uses the
# Postgres registry instead (seeded by `python -m scripts.train --if-empty`).
FROM python:3.13.5-slim-bookworm AS build

ENV PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY app ./app
COPY scripts ./scripts
COPY pipelines ./pipelines
COPY migrations ./migrations
COPY schemas ./schemas
COPY examples ./examples
RUN python -m scripts.train --registry-dir /app/model_registry

# Runtime stage: the virtualenv, the code and the baked registry; no build tools, no
# test dependencies, non-root user.
FROM python:3.13.5-slim-bookworm AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH=/opt/venv/bin:$PATH \
    REGISTRY_DIR=/app/model_registry

RUN groupadd --gid 10001 app && useradd --uid 10001 --gid app --no-create-home --shell /usr/sbin/nologin app

WORKDIR /app
COPY --from=build /opt/venv /opt/venv
COPY --from=build --chown=app:app /app /app

USER 10001:10001
EXPOSE 8000 9102

HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=3 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2).status == 200 else 1)"

# The same image runs the Kafka log consumer (python -m app.log_consumer), the migration
# runner (python -m app.migrate) and the seed step (python -m scripts.train --if-empty).
CMD ["uvicorn", "app.main:get_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--timeout-graceful-shutdown", "20"]
