# syntax=docker/dockerfile:1.7
# Build stage: install the runtime dependencies into a virtual environment.
FROM python:3.13.1-slim-bookworm AS build

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH

WORKDIR /src
COPY requirements.txt .
# requirements.txt only: pytest, respx and ruff stay out of the image.
RUN pip install -r requirements.txt

COPY incident_agents ./incident_agents
COPY schemas ./schemas
COPY data ./data
RUN python -m compileall -q incident_agents

# Runtime stage: the venv and the application, no build caches.
FROM python:3.13.1-slim-bookworm AS runtime

ENV PATH=/opt/venv/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    LLM_PROVIDER=standin

RUN groupadd --gid 10001 app && useradd --uid 10001 --gid app --no-create-home app

COPY --from=build /opt/venv /opt/venv
WORKDIR /app
COPY --from=build --chown=app:app /src/incident_agents ./incident_agents
COPY --from=build --chown=app:app /src/schemas ./schemas
COPY --from=build --chown=app:app /src/data ./data

USER 10001:10001
EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=3 \
  CMD ["python", "-c", "import sys, urllib.request; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2).status == 200 else 1)"]

# Without DATABASE_URL the API keeps incidents in memory and runs alerts synchronously.
# The same image runs the Kafka worker (python -m incident_agents worker), the migrations
# (python -m incident_agents migrate) and the evaluation; see docker-compose.yml and k8s/.
CMD ["uvicorn", "incident_agents.api:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000", \
     "--timeout-graceful-shutdown", "20"]
