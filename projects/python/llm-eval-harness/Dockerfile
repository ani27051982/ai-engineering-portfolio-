# syntax=docker/dockerfile:1
# Two stages: dependencies are installed into a virtualenv in the build stage, and the runtime stage gets
# only that virtualenv and the application files (no pip cache, no test dependencies, no build tools).
# confluent-kafka and psycopg[binary] ship manylinux wheels, so no compiler is needed in either stage.
ARG PYTHON_IMAGE=python:3.13.1-slim-bookworm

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
COPY evalh ./evalh
COPY schemas ./schemas
COPY suites ./suites
COPY baselines ./baselines
COPY examples ./examples
RUN mkdir -p /app/reports && chown app:app /app/reports
USER 10001:10001

# A CLI, not a server: nothing listens on a port. Workers and the results sink touch the file named by
# EVALH_HEARTBEAT_FILE from their main loop; one-shot commands set no file and always report healthy.
# 660 s covers the worker's longest legitimate pause (one trial, bounded by max.poll.interval.ms 600 s).
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD ["python", "-m", "evalh", "healthcheck", "--max-age", "660"]

# Override the command for the other roles: `worker`, `results-sink`, `migrate`, `topics`, `trend SUITE`.
ENTRYPOINT ["python", "-m", "evalh"]
CMD ["run", "suites/support_agent.yaml", "--target", "demo", "--out", "reports", "--baseline", "baselines/support_agent.json"]
