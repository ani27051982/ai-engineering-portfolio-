# Build, test and run targets for the Java payments ledger. Everything except test-integration, run-platform and
# run-worker needs no services (Maven and npm download their packages the first time).
#
# Author: Animesh Kumar Dubey

.PHONY: help test test-java test-ui test-integration test-browser golden-update build run services run-platform \
        run-worker demo realm ui-install ui-dev docker-build docker-up k8s-local clean

JAR := service/target/payments-ledger-service-0.1.0.jar
# Local services for the platform targets; override on the command line.
DATABASE_URL ?= postgresql://ledger:ledger-local@localhost:5432/ledger_java
REDIS_URL ?= redis://localhost:6379/10
KAFKA_BOOTSTRAP_SERVERS ?= localhost:9092
# With a real database the service insists on sign-in. This is the Keycloak of docker compose.
SIGN_IN := OIDC_ISSUER_URI=http://localhost:8082/realms/payments-ledger-java OIDC_AUDIENCE=payments-ledger-java-api

help:
	@echo "test              Java build and tests (unit + regression, no services), then the web UI checks"
	@echo "test-java         mvn -B verify (no services needed)"
	@echo "test-ui           web UI: typecheck, lint, format check, Vitest, production build (npm ci first if needed)"
	@echo "test-integration  Java integration tests against Postgres, Redis and Kafka (DATABASE_URL, REDIS_URL,"
	@echo "                  KAFKA_BOOTSTRAP_SERVERS); a test whose variable is unset is skipped"
	@echo "test-browser      every role signs in with a browser; needs docker-up in another terminal"
	@echo "golden-update     rewrite the regression goldens in service/src/test/resources/golden"
	@echo "build             build the service jar"
	@echo "run               run the service on :8080, everything in memory (demo profile), without sign-in"
	@echo "services          start Postgres, Redis, Kafka and Keycloak alone with docker compose"
	@echo "run-platform      run the API on :8080 against Postgres, Redis, Kafka and Keycloak (outbox relay on)"
	@echo "run-worker        run the statements consumer on :8081 against the same services"
	@echo "demo              seed merchants, run 200 synthetic payments with retries, refunds and a reconciliation"
	@echo "realm             write the Keycloak realms again after a change of sign-in/sign-in.json"
	@echo "ui-install        npm ci in frontend/"
	@echo "ui-dev            Vite dev server on :5173, proxying /api to :8080"
	@echo "docker-build      build the images of the service, the web UI, the sign-in gateway and Keycloak"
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

test-browser: | frontend/node_modules
	cd frontend && npx playwright install chromium && npm run e2e

golden-update:
	cd service && mvn -B -q verify -Dgolden.update=true

build:
	cd service && mvn -B -q -DskipTests package

run: build
	java -jar $(JAR) --spring.profiles.active=demo

services:
	docker compose up --detach --wait postgres redis kafka keycloak

run-platform: build
	$(SIGN_IN) DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
	LEDGER_KAFKA_STATEMENTSENABLED=false java -jar $(JAR)

run-worker: build
	$(SIGN_IN) DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
	LEDGER_RELAY_ENABLED=false PORT=8081 java -jar $(JAR)

demo:
	bash scripts/demo.sh

realm:
	python3 ../../../shared/sign-in-gateway/keycloak/make_realm.py sign-in/sign-in.json

ui-install:
	cd frontend && npm ci

ui-dev:
	cd frontend && npm run dev

docker-build:
	docker build -t payments-ledger-java:local .
	docker build -t payments-ledger-java-ui:local frontend
	docker build -t sign-in-gateway:local ../../../shared/sign-in-gateway
	docker build -t sign-in-keycloak:local ../../../shared/sign-in-gateway/keycloak

docker-up:
	docker compose up --build

k8s-local: docker-build
	kind load docker-image payments-ledger-java:local payments-ledger-java-ui:local sign-in-gateway:local \
		sign-in-keycloak:local
	kubectl create namespace identity --dry-run=client -o yaml | kubectl apply -f -
	kubectl -n identity create configmap realm-payments-ledger-java --dry-run=client -o yaml \
		--from-file=payments-ledger-java.json=sign-in/realm-local.json | kubectl apply -f -
	kubectl apply -k ../../../shared/sign-in-gateway/k8s/keycloak/overlays/local
	kubectl apply -k k8s/overlays/local

clean:
	cd service && mvn -B -q clean
	rm -rf frontend/dist
