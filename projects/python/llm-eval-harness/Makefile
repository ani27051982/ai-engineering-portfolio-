PYTHON ?= python3
SUITE ?= suites/support_agent.yaml
BASELINE ?= baselines/support_agent.json

.PHONY: install test test-kafka test-integration test-all validate eval eval-regressed eval-distributed trend-demo \
        migrate eval-db trend-db judge-cache-stats baseline docker-build clean

install:
	@echo "Dependencies are not installed by this target. To install them run:"
	@echo "  $(PYTHON) -m pip install -r requirements-dev.txt"

test:
	$(PYTHON) -m pytest

# Integration tests against a real broker (they are skipped when KAFKA_BOOTSTRAP_SERVERS is unset).
KAFKA_BOOTSTRAP_SERVERS ?= localhost:9092
test-kafka:
	KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) $(PYTHON) -m pytest -m kafka

# Integration tests against a real Postgres and Redis (each test module uses its own schema and key prefix).
DATABASE_URL ?= postgresql://portfolio:portfolio@localhost:5432/eval_harness
REDIS_URL ?= redis://localhost:6379/4
test-integration:
	DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) $(PYTHON) -m pytest -m "postgres or redis"

# Everything, including the Postgres + Redis + Kafka end-to-end test.
test-all:
	DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) $(PYTHON) -m pytest

migrate:
	DATABASE_URL=$(DATABASE_URL) $(PYTHON) -m evalh migrate

# Demo agent with Postgres and Redis: the run is stored, the judge cache is used, the gate reads the
# latest passing run on main from Postgres once one exists.
eval-db:
	DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) $(PYTHON) -m evalh run $(SUITE) --target demo --out reports/db --baseline $(BASELINE)

trend-db:
	DATABASE_URL=$(DATABASE_URL) $(PYTHON) -m evalh trend support-agent --by-case

judge-cache-stats:
	REDIS_URL=$(REDIS_URL) $(PYTHON) -m evalh judge-cache stats

validate:
	$(PYTHON) -m evalh validate $(SUITE)

# Demo agent against the committed baseline: exits 0 when the gate passes.
eval:
	$(PYTHON) -m evalh run $(SUITE) --target demo --out reports/demo --baseline $(BASELINE)

# Deliberately degraded agent: the gate fails and this target exits non-zero.
eval-regressed:
	$(PYTHON) -m evalh run $(SUITE) --target demo-regressed --out reports/regressed --baseline $(BASELINE)

# Coordinator and two workers in this process over the in-memory bus (no broker): same gate result.
eval-distributed:
	$(PYTHON) -m evalh run $(SUITE) --target demo --transport memory --workers 2 --out reports/distributed --baseline $(BASELINE)

# Three runs over the in-memory bus, then the trend read back from the run history topic.
trend-demo:
	$(PYTHON) examples/trend_demo.py

# Re-record the baseline from the demo agent (review the diff before committing it).
baseline:
	$(PYTHON) -m evalh baseline $(SUITE) --target demo --out $(BASELINE)

docker-build:
	docker build -t llm-eval-harness:local .

clean:
	rm -rf reports .pytest_cache
