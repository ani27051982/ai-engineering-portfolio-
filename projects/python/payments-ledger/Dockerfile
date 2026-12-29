# syntax=docker/dockerfile:1
# Container image for the payments ledger API. The same image runs the outbox relay
# (python -m ledger.relay), the statements consumer (python -m ledger.consumer) and the
# migration runner (python -m ledger.migrate).
#
# Author: Animesh Kumar Dubey

# Build stage: install the runtime dependencies into a virtualenv so the runtime stage
# carries no compiler or pip cache.
FROM python:3.13.5-slim-bookworm AS build

ENV PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY ledger ./ledger
COPY migrations ./migrations
COPY schemas ./schemas
COPY data ./data
COPY permissions.json .

# Runtime stage: the virtualenv and the code, non-root user.
FROM python:3.13.5-slim-bookworm AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH=/opt/venv/bin:$PATH

RUN groupadd --gid 10001 app && useradd --uid 10001 --gid app --no-create-home --shell /usr/sbin/nologin app

WORKDIR /app
COPY --from=build /opt/venv /opt/venv
COPY --from=build --chown=app:app /app /app

USER 10001:10001
EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=3 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2).status == 200 else 1)"

CMD ["uvicorn", "ledger.api:get_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--timeout-graceful-shutdown", "20"]
