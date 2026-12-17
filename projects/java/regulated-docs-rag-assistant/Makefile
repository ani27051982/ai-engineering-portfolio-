# Developer commands for the Java regulated-docs RAG assistant (offline by default; run-services and
# integration use the local Postgres, Redis and Kafka).
#
# Author: Animesh Kumar Dubey

MVN ?= mvn
PORT ?= 8080
PG ?= postgresql://portfolio:portfolio@localhost:5432/regrag_java
REDIS ?= redis://localhost:6379/12
KAFKA ?= localhost:9092
JAR = target/regulated-docs-rag-assistant-0.1.0.jar

.PHONY: build test integration package run run-services eval eval-degraded gate gate-degraded goldens baseline \
        ui-install ui ui-test ui-check docker-build docker-build-ui k8s clean

build:
	$(MVN) -B -q -DskipTests package

# unit and regression tests (integration tests are excluded by default)
test:
	$(MVN) -B verify

# against real Postgres (pgvector), Redis and Kafka
integration:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(MVN) -B verify -Pintegration

$(JAR):
	$(MVN) -B -q -DskipTests package

package: $(JAR)

# offline: in-memory index, audit and stats; no services
run: $(JAR)
	PORT=$(PORT) java -jar $(JAR)

run-services: $(JAR)
	PORT=$(PORT) DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) java -jar $(JAR)

eval: $(JAR)
	java -jar $(JAR) eval run --k 5 --out reports/eval_default.json

eval-degraded: $(JAR)
	java -jar $(JAR) eval run --k 5 --config degraded --out reports/eval_degraded.json

# the regression gate against baselines/baseline.json: default must pass, degraded must fail
gate: $(JAR)
	java -jar $(JAR) eval gate --baseline baselines/baseline.json --config default

gate-degraded: $(JAR)
	java -jar $(JAR) eval gate --baseline baselines/baseline.json --config degraded

# after an intended behaviour change: rewrite the golden eval reports, then review the diff
goldens:
	$(MVN) -B test -Dtest=GoldenReportTest -Dregrag.regenerateGoldens=true -Dsurefire.failIfNoSpecifiedTests=false

# rewrite the gate baseline from a fresh default run (the report without per-question rows and latency)
baseline: $(JAR)
	java -jar $(JAR) eval run --k 5 --out reports/eval_default.json
	python3 -c "import json; r = json.load(open('reports/eval_default.json')); \
	  [r.pop(k) for k in ('per_question', 'latency_ms')]; \
	  json.dump(r, open('baselines/baseline.json', 'w'), indent=2); open('baselines/baseline.json', 'a').write('\\n')"

ui-install:
	cd frontend && npm ci --no-audit --no-fund

ui:
	cd frontend && npm run dev

ui-test:
	cd frontend && npm test

ui-check:
	cd frontend && npm run lint && npm run format:check && npm run typecheck && npm test && npm run build

docker-build:
	docker build -t regulated-docs-rag-assistant:local .

docker-build-ui:
	docker build -t regulated-docs-rag-assistant-ui:local frontend

k8s:
	kubectl kustomize k8s/base > /dev/null
	for overlay in local aws azure gcp; do kubectl kustomize "k8s/overlays/$$overlay" > /dev/null; done

clean:
	$(MVN) -B -q clean
	rm -rf reports
