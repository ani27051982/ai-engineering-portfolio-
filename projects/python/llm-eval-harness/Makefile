PYTHON ?= python3
SUITE ?= suites/support_agent.yaml
BASELINE ?= baselines/support_agent.json

.PHONY: install test test-kafka validate eval eval-regressed eval-distributed trend-demo baseline clean

install:
	@echo "Dependencies are not installed by this target. To install them run:"
	@echo "  $(PYTHON) -m pip install -r requirements-dev.txt"

test:
	$(PYTHON) -m pytest

# Integration tests against a real broker (they are skipped when KAFKA_BOOTSTRAP_SERVERS is unset).
KAFKA_BOOTSTRAP_SERVERS ?= localhost:9092
test-kafka:
	KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) $(PYTHON) -m pytest -m kafka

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

clean:
	rm -rf reports .pytest_cache
