# syntax=docker/dockerfile:1.7
# Build stage: install the runtime dependencies into a virtual environment.
FROM python:3.13.1-slim-bookworm AS build

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH

WORKDIR /src
COPY requirements.txt .
# requirements.txt only: pytest and other dev tools stay out of the image.
RUN pip install -r requirements.txt

COPY docqa ./docqa
COPY schemas ./schemas
COPY data ./data
# The offline default (no DATABASE_URL): a SQLite store with the sample corpus already
# in it, so `docker run` answers out of the box. With DATABASE_URL the file is unused.
RUN python -m docqa --db var/docqa.db ingest data/sample && python -m compileall -q docqa

# Runtime stage: the venv and the application, no compilers or build caches.
FROM python:3.13.1-slim-bookworm AS runtime

ENV PATH=/opt/venv/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DOCQA_DB=/app/var/docqa.db \
    DOCQA_BLOB_DIR=/app/var/blobs

RUN groupadd --gid 10001 app && useradd --uid 10001 --gid app --no-create-home app

COPY --from=build /opt/venv /opt/venv
WORKDIR /app
COPY --from=build --chown=app:app /src/docqa ./docqa
COPY --from=build --chown=app:app /src/schemas ./schemas
COPY --from=build --chown=app:app /src/data ./data
COPY --from=build --chown=app:app /src/var ./var
RUN mkdir -p /app/var/blobs && chown -R app:app /app/var

USER 10001:10001
EXPOSE 8000

# Readiness of the store included: /health counts documents in SQLite or Postgres.
HEALTHCHECK --interval=15s --timeout=3s --start-period=15s --retries=3 \
  CMD ["python", "-c", "import sys, urllib.request; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2).status == 200 else 1)"]

# The same image runs the Kafka worker (python -m docqa worker), the migrations
# (python -m docqa migrate) and the analytics consumer; see docker-compose.yml and k8s/.
CMD ["uvicorn", "docqa.api:get_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
