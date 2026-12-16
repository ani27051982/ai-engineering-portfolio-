FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DOCQA_DB=/app/var/docqa.db \
    DOCQA_BLOB_DIR=/app/var/blobs

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY docqa ./docqa
COPY schemas ./schemas
COPY data ./data

# Ingest the sample corpus into the image so the service answers out of the box.
RUN python -m docqa ingest data/sample && mkdir -p var/blobs

RUN useradd --create-home --uid 10001 app && chown -R app:app /app
USER app

EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/health').status == 200 else 1)"

# The same image runs the Kafka worker: python -m docqa worker (see docker-compose.yml).
CMD ["uvicorn", "docqa.api:get_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
