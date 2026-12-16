PYTHON ?= python3
PORT ?= 8000
DOCQA_DB ?= var/docqa.db
DOCQA_API_KEY ?= dev-api-key
DOCQA_BLOB_DIR ?= var/blobs
KAFKA ?= localhost:9092
Q ?= How many days of annual leave do full-time employees get?

export DOCQA_DB DOCQA_API_KEY DOCQA_BLOB_DIR

.PHONY: install sample ingest-sample run ask search eval test clean \
        run-kafka worker analytics kafka-demo test-kafka

install:
	$(PYTHON) -m pip install -r requirements-dev.txt

# regenerate data/sample/*.pdf from data/sample/source/*.txt (output is byte for byte stable)
sample:
	$(PYTHON) -m scripts.build_sample_pdfs

ingest-sample:
	$(PYTHON) -m docqa ingest data/sample

run:
	$(PYTHON) -m uvicorn docqa.api:get_app --factory --host 0.0.0.0 --port $(PORT)

ask:
	$(PYTHON) -m docqa ask "$(Q)"

search:
	$(PYTHON) -m docqa search "$(Q)"

# separate store, so documents uploaded through the API do not change the numbers
eval:
	DOCQA_DB=var/eval.db $(PYTHON) -m docqa ingest data/sample > /dev/null
	DOCQA_DB=var/eval.db $(PYTHON) -m docqa eval --out var/eval_report.json

test:
	$(PYTHON) -m pytest

# Kafka mode against a broker on $(KAFKA), e.g. `docker compose up -d kafka kafka-init`
run-kafka:
	INGEST_MODE=kafka KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m uvicorn docqa.api:get_app --factory --host 0.0.0.0 --port $(PORT)

worker:
	KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m docqa worker

analytics:
	KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m docqa analytics

# the whole Kafka flow on the in-memory broker; prints every record (no broker needed)
kafka-demo:
	$(PYTHON) -m scripts.kafka_demo

# integration tests against a real broker (skipped by `make test`)
test-kafka:
	KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m pytest -m kafka

clean:
	rm -rf var
