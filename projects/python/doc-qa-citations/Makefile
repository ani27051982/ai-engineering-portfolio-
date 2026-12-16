PYTHON ?= python3
PORT ?= 8000
DOCQA_DB ?= var/docqa.db
DOCQA_API_KEY ?= dev-api-key
Q ?= How many days of annual leave do full-time employees get?

export DOCQA_DB DOCQA_API_KEY

.PHONY: install sample ingest-sample run ask search eval test clean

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

clean:
	rm -rf var
