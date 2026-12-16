PYTHON ?= python3
ADMIN_TOKEN ?= dev-admin-token
PORT ?= 8000
REGISTRY_DIR ?= model_registry

export ADMIN_TOKEN REGISTRY_DIR

.PHONY: install train test run pipeline traffic clean-registry

install:
	$(PYTHON) -m pip install -r requirements-dev.txt

train:
	$(PYTHON) -m scripts.train --registry-dir $(REGISTRY_DIR)

test:
	$(PYTHON) -m pytest

run:
	$(PYTHON) -m uvicorn app.main:get_app --factory --host 0.0.0.0 --port $(PORT)

# train -> register -> start shadow (via the admin API if the server is up, else the state file)
pipeline:
	SERVING_URL=http://localhost:$(PORT) $(PYTHON) -m pipelines.run_pipeline --registry-dir $(REGISTRY_DIR)

traffic:
	$(PYTHON) -m scripts.send_traffic --base-url http://localhost:$(PORT) --n 300

clean-registry:
	rm -rf $(REGISTRY_DIR)
