# Build, test and run targets for the Java payments ledger. Everything except test-integration, run-platform and
# run-worker needs no services (Maven and npm download their packages the first time).
#
# Author: Animesh Kumar Dubey

.PHONY: help test test-java test-ui test-integration golden-update build run run-platform run-worker demo \
        ui-install ui-dev docker-build docker-up k8s-local clean

JAR := service/target/payments-ledger-service-0.1.0.jar
# Local services for the platform targets; override on the command line.
DATABASE_URL ?= postgresql://ledger:ledger-local@localhost:5432/ledger_java
REDIS_URL ?= redis://localhost:6379/10
KAFKA_BOOTSTRAP_SERVERS ?= localhost:9092

help:
	@echo "test              Java build and tests (unit + regression, no services), then the web UI checks"
	@echo "test-java         mvn -B verify (no services needed)"
	@echo "test-ui           web UI: typecheck, lint, format check, Vitest, production build (npm ci first if needed)"
	@echo "test-integration  Java integration tests against Postgres, Redis and Kafka (DATABASE_URL, REDIS_URL,"
	@echo "                  KAFKA_BOOTSTRAP_SERVERS); a test whose variable is unset is skipped"
	@echo "golden-update     rewrite the regression goldens in service/src/test/resources/golden"
	@echo "build             build the service jar"
	@echo "run               run the service on :8080, everything in memory (demo profile)"
	@echo "run-platform      run the API on :8080 against Postgres, Redis and Kafka (outbox relay on)"
	@echo "run-worker        run the statements consumer on :8081 against the same services"
	@echo "demo              seed merchants, run 200 synthetic payments with retries, refunds and a reconciliation"
	@echo "ui-install        npm ci in frontend/"
	@echo "ui-dev            Vite dev server on :5173, proxying /api to :8080"
	@echo "docker-build      build the images payments-ledger-java:local and payments-ledger-java-ui:local"
	@echo "docker-up         build and start the full stack with docker compose"
	@echo "k8s-local         build, load into kind and apply k8s/overlays/local"

test-java:
	cd service && mvn -B -q verify

frontend/node_modules:
	cd frontend && npm ci

test-ui: | frontend/node_modules
	cd frontend && npm run typecheck && npm run lint && npm run format:check && npm test && npm run build

test: test-java test-ui

test-integration:
	cd service && DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
		mvn -B verify -Pintegration

golden-update:
	cd service && mvn -B -q verify -Dgolden.update=true

build:
	cd service && mvn -B -q -DskipTests package

run: build
	java -jar $(JAR) --spring.profiles.active=demo

run-platform: build
	DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
	LEDGER_KAFKA_STATEMENTSENABLED=false java -jar $(JAR)

run-worker: build
	DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
	LEDGER_RELAY_ENABLED=false PORT=8081 java -jar $(JAR)

demo:
	bash scripts/demo.sh

ui-install:
	cd frontend && npm ci

ui-dev:
	cd frontend && npm run dev

docker-build:
	docker build -t payments-ledger-java:local .
	docker build -t payments-ledger-java-ui:local frontend

docker-up:
	docker compose up --build

k8s-local: docker-build
	kind load docker-image payments-ledger-java:local payments-ledger-java-ui:local
	kubectl apply -k k8s/overlays/local

clean:
	cd service && mvn -B -q clean
	rm -rf frontend/dist
