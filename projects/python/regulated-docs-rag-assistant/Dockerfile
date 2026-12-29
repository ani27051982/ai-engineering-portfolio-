# syntax=docker/dockerfile:1.7
# API image for regulated-docs-rag-assistant; the same image runs the migrations, the outbox
# relay, the statistics consumer and the evaluation CLI.
#
# Author: Animesh Kumar Dubey

# Build stage: the runtime dependencies in a virtual environment.
FROM python:3.13.5-slim-bookworm AS build
ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH
WORKDIR /src
COPY requirements.txt .
# requirements.txt only: test tools stay out of the image
RUN pip install -r requirements.txt
COPY regrag ./regrag
COPY schemas ./schemas
COPY data ./data
COPY baselines ./baselines
RUN python -m compileall -q regrag

# Runtime stage: the venv and the application, no build caches.
FROM python:3.13.5-slim-bookworm AS runtime
ENV PATH=/opt/venv/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
RUN groupadd --gid 10001 app && useradd --uid 10001 --gid app --no-create-home --shell /usr/sbin/nologin app
COPY --from=build /opt/venv /opt/venv
WORKDIR /app
COPY --from=build --chown=app:app /src/regrag ./regrag
COPY --from=build --chown=app:app /src/schemas ./schemas
COPY --from=build --chown=app:app /src/data ./data
COPY --from=build --chown=app:app /src/baselines ./baselines
USER 10001:10001
EXPOSE 8000

# /readyz checks the index and the store; Redis is only reported, because the API works without it
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=3 \
  CMD ["python", "-c", "import sys, urllib.request; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/readyz', timeout=2).status == 200 else 1)"]

CMD ["uvicorn", "regrag.api:get_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
