# syntax=docker/dockerfile:1
# Container image of llmobs: the collector and query API, the online-evals consumer, the outbox relay
# and the one-shot commands (migrate, topics, demo, evals). Two stages: dependencies go into a
# virtualenv in the build stage and the runtime stage gets only that virtualenv and the app files.
# confluent-kafka and psycopg[binary] ship manylinux wheels, so no compiler is needed.
#
# Author: Animesh Kumar Dubey
ARG PYTHON_IMAGE=python:3.13.5-slim-bookworm

FROM ${PYTHON_IMAGE} AS build
ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH
COPY requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt

FROM ${PYTHON_IMAGE} AS runtime
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH=/opt/venv/bin:$PATH
RUN groupadd --system --gid 10001 app \
 && useradd --system --uid 10001 --gid app --home-dir /app --shell /usr/sbin/nologin app
WORKDIR /app
COPY --from=build /opt/venv /opt/venv
# Application files stay owned by root (read-only for the app user); only reports/ is writable.
COPY llmobs ./llmobs
COPY config ./config
COPY data ./data
COPY schemas ./schemas
RUN mkdir -p /app/reports && chown app:app /app/reports
USER 10001:10001
EXPOSE 8000

# The health check fits the default command (the API). The worker roles override it in compose and
# Kubernetes, where liveness comes from the orchestrator instead.
HEALTHCHECK --interval=15s --timeout=3s --start-period=15s --retries=3 \
    CMD ["python", "-c", "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2).status == 200 else 1)"]

# Other roles: `online-evals`, `relay`, `migrate`, `topics`, `demo --collector URL`, `evals run --variant pro`.
ENTRYPOINT ["python", "-m", "llmobs"]
CMD ["serve", "--host", "0.0.0.0", "--port", "8000"]
