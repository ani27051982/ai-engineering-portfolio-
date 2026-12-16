# syntax=docker/dockerfile:1.7
# Build stage: runtime dependencies in a virtual environment, plus the synthetic retail
# warehouse as a read-only DuckDB file (the offline default) and the evaluation report of
# the stand-in generator on it, which GET /evaluation serves to the web UI.
FROM python:3.12.8-slim-bookworm AS build

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH

WORKDIR /src
COPY requirements.txt .
# requirements.txt only: pytest, respx and ruff stay out of the image.
RUN pip install -r requirements.txt

COPY sqlagent ./sqlagent
COPY semantic ./semantic
COPY prompts ./prompts
COPY schemas ./schemas
COPY data ./data
RUN python -m compileall -q sqlagent \
 && python -m sqlagent load-warehouse --backend duckdb --path var/retail.duckdb > /dev/null \
 && python -m sqlagent eval --output var/eval_report.json --no-store > /dev/null

# Runtime stage: the venv and the application, no build caches.
FROM python:3.12.8-slim-bookworm AS runtime

ENV PATH=/opt/venv/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    WAREHOUSE_PATH=/app/var/retail.duckdb \
    EVAL_REPORT_PATH=/app/var/eval_report.json

RUN groupadd --gid 10001 app && useradd --uid 10001 --gid app --no-create-home app

COPY --from=build /opt/venv /opt/venv
WORKDIR /app
COPY --from=build --chown=app:app /src/sqlagent ./sqlagent
COPY --from=build --chown=app:app /src/semantic ./semantic
COPY --from=build --chown=app:app /src/prompts ./prompts
COPY --from=build --chown=app:app /src/schemas ./schemas
COPY --from=build --chown=app:app /src/data ./data
# the warehouse file is opened read-only, so it stays owned by root
COPY --from=build /src/var ./var

USER 10001:10001
EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=3 \
  CMD ["python", "-c", "import sys, urllib.request; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/readyz', timeout=2).status == 200 else 1)"]

# The same image runs the migrations and the warehouse load (python -m sqlagent migrate,
# load-warehouse --backend postgres, index-schema) and both workers (worker --role audit|feedback).
CMD ["uvicorn", "sqlagent.api:app_from_env", "--factory", "--host", "0.0.0.0", "--port", "8000"]
