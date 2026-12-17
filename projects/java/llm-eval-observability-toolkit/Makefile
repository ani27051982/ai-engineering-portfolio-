# Common tasks for the Java toolkit. Offline targets need only a JDK 21 and Maven; `integration` needs the
# local Postgres, Redis and Kafka (override the URLs below); the ui-* targets need Node 22.
#
#   make test          unit + regression tests (offline)
#   make run-demo      service on :8080 with the demo day and three offline runs seeded in memory
#   make gate-good     lite-v2 vs pro: the gate passes (exit 0)
#   make gate-bad      lite vs pro: the gate fails (exit 1)
#
# Author: Animesh Kumar Dubey

MVN ?= mvn -B
JAR := target/llm-eval-observability-toolkit-0.1.0.jar
REPORTS := reports
DATABASE_URL ?= postgresql://portfolio:portfolio@localhost:5432/llmobs_java
REDIS_URL ?= redis://localhost:6379/14
KAFKA_BOOTSTRAP_SERVERS ?= localhost:9092

.PHONY: build test integration goldens run run-demo evals gate-good gate-bad demo \
        ui-install ui-check ui-test ui-build ui-dev docker k8s-render clean

build:
	$(MVN) -DskipTests package

test:
	$(MVN) verify

integration:
	DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
		$(MVN) verify -Pintegration

# Rewrites src/test/resources/golden/*.json from the current code; review the diff before committing.
goldens:
	$(MVN) test -Dtest=RegressionTest -Dllmobs.updateGoldens=true

$(JAR):
	$(MVN) -DskipTests package

# In memory unless DATABASE_URL, REDIS_URL or KAFKA_BOOTSTRAP_SERVERS is set in the environment.
run: $(JAR)
	java -jar $(JAR)

run-demo: $(JAR)
	LLMOBS_SEED_DEMO=true java -jar $(JAR)

evals: $(JAR)
	mkdir -p $(REPORTS)
	for v in pro lite lite-v2; do java -jar $(JAR) evals run --variant $$v --out $(REPORTS)/offline_$$v.json || exit 1; done

gate-good: evals
	java -jar $(JAR) evals gate --baseline $(REPORTS)/offline_pro.json --candidate $(REPORTS)/offline_lite-v2.json --out $(REPORTS)/gate_lite-v2.json

gate-bad: evals
	java -jar $(JAR) evals gate --baseline $(REPORTS)/offline_pro.json --candidate $(REPORTS)/offline_lite.json --out $(REPORTS)/gate_lite.json

demo: $(JAR)
	mkdir -p $(REPORTS)
	java -jar $(JAR) demo --out $(REPORTS)/demo.json

ui-install:
	cd frontend && npm ci

ui-check:
	cd frontend && npm run typecheck && npm run lint && npm run format:check

ui-test:
	cd frontend && npm test

ui-build:
	cd frontend && npm run build

# Vite on :5173, proxying /api/ to the service on :8080 (make run-demo in another terminal).
ui-dev:
	cd frontend && npm run dev

docker:
	docker build -t llm-eval-observability-toolkit-java:local .
	docker build -t llm-eval-observability-toolkit-java-ui:local frontend

k8s-render:
	for o in local aws azure gcp; do kubectl kustomize k8s/overlays/$$o > /dev/null && echo "k8s/overlays/$$o ok" || exit 1; done

clean:
	$(MVN) clean
	rm -rf $(REPORTS) frontend/dist
