PYTHON ?= python3
SUITE ?= suites/support_agent.yaml
BASELINE ?= baselines/support_agent.json

.PHONY: install test validate eval eval-regressed baseline clean

install:
	@echo "Dependencies are not installed by this target. To install them run:"
	@echo "  $(PYTHON) -m pip install -r requirements-dev.txt"

test:
	$(PYTHON) -m pytest

validate:
	$(PYTHON) -m evalh validate $(SUITE)

# Demo agent against the committed baseline: exits 0 when the gate passes.
eval:
	$(PYTHON) -m evalh run $(SUITE) --target demo --out reports/demo --baseline $(BASELINE)

# Deliberately degraded agent: the gate fails and this target exits non-zero.
eval-regressed:
	$(PYTHON) -m evalh run $(SUITE) --target demo-regressed --out reports/regressed --baseline $(BASELINE)

# Re-record the baseline from the demo agent (review the diff before committing it).
baseline:
	$(PYTHON) -m evalh baseline $(SUITE) --target demo --out $(BASELINE)

clean:
	rm -rf reports .pytest_cache
