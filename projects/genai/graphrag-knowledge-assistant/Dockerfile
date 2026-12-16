# syntax=docker/dockerfile:1.7
# Build stage: runtime dependencies in a virtual environment, plus a pre-built index of
# the synthetic corpus for the offline default (in-memory store with a JSON snapshot) and
# the evaluation report of that index, which GET /evaluation serves to the web UI.
FROM python:3.12.8-slim-bookworm AS build

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH

WORKDIR /src
COPY requirements.txt .
# requirements.txt only: pytest, respx and ruff stay out of the image.
RUN pip install -r requirements.txt

COPY graphrag_kb ./graphrag_kb
COPY prompts ./prompts
COPY schemas ./schemas
COPY data ./data
RUN python -m compileall -q graphrag_kb \
 && python -m graphrag_kb --snapshot var/graph.json index --corpus data/corpus > /dev/null \
 && python -m graphrag_kb --snapshot /tmp/eval-graph.json eval --index-corpus data/corpus \
      --out var/eval_report.json > /dev/null \
 && rm /tmp/eval-graph.json

# Runtime stage: the venv and the application, no build caches.
FROM python:3.12.8-slim-bookworm AS runtime

ENV PATH=/opt/venv/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    KG_SNAPSHOT=/app/var/graph.json \
    KG_EVAL_REPORT=/app/var/eval_report.json

RUN groupadd --gid 10001 app && useradd --uid 10001 --gid app --no-create-home app

COPY --from=build /opt/venv /opt/venv
WORKDIR /app
COPY --from=build --chown=app:app /src/graphrag_kb ./graphrag_kb
COPY --from=build --chown=app:app /src/prompts ./prompts
COPY --from=build --chown=app:app /src/schemas ./schemas
COPY --from=build --chown=app:app /src/data ./data
COPY --from=build --chown=app:app /src/var ./var

USER 10001:10001
EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=3s --start-period=15s --retries=3 \
  CMD ["python", "-c", "import sys, urllib.request; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/readyz', timeout=2).status == 200 else 1)"]

# The same image runs the migrations (python -m graphrag_kb migrate), the extraction
# worker (worker --role extract) and the community worker (worker --role communities).
CMD ["uvicorn", "graphrag_kb.api:get_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
