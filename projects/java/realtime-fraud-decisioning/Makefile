# Author: Animesh Kumar Dubey

.PHONY: help install train test test-py test-java test-ui test-integration test-browser build run services \
        run-platform run-worker demo load-check realm ui-dev docker-build docker-up k8s-local clean

PY ?= python3
JAR := service/target/fraud-decisioning-service-0.1.0.jar
# Local services for the platform targets; override on the command line.
DATABASE_URL ?= postgresql://fraud:fraud-local@localhost:5432/fraud
REDIS_URL ?= redis://localhost:6379/2
KAFKA_BOOTSTRAP_SERVERS ?= localhost:9092
# With a real database the service insists on sign-in. This is the Keycloak of docker compose.
SIGN_IN := OIDC_ISSUER_URI=http://localhost:8082/realms/fraud-decisioning OIDC_AUDIENCE=fraud-decisioning-api
# The kind cluster that k8s-local loads the images into (kind create cluster --name fraud).
KIND_CLUSTER ?= fraud

help:
	@echo "install           install Python training dependencies"
	@echo "train             generate synthetic data, train, write model/fraud_model.json and training/metrics.json"
	@echo "test              Python tests and the offline Java build (no services needed)"
	@echo "test-ui           web UI: typecheck, lint, format check, Vitest, production build (npm ci first if needed)"
	@echo "test-integration  Java integration tests against Postgres, Redis and Kafka (DATABASE_URL, REDIS_URL,"
	@echo "                  KAFKA_BOOTSTRAP_SERVERS); a test whose variable is unset is skipped"
	@echo "test-browser      every role signs in with a browser; needs docker-up in another terminal"
	@echo "build             build the service jar"
	@echo "run               run the service on :8080, everything in memory (demo profile), without sign-in"
	@echo "services          start Postgres, Redis, Kafka and Keycloak alone with docker compose"
	@echo "run-platform      run the API on :8080 against Postgres, Redis, Kafka and Keycloak (outbox relay on)"
	@echo "run-worker        run the Kafka consumers on :8081 against the same services"
	@echo "demo              run the README curl walkthrough against a running service"
	@echo "load-check        small local load check against a running service"
	@echo "realm             write the Keycloak realms again after a change of sign-in/sign-in.json"
	@echo "ui-dev            Angular dev server on :4200, proxying /api to :8080"
	@echo "docker-build      build the images of the service, the web UI, the sign-in gateway and Keycloak"
	@echo "docker-up         build and start the full stack with docker compose"
	@echo "k8s-local         build, load into the kind cluster KIND_CLUSTER (fraud) and apply k8s/overlays/local"

install:
	$(PY) -m pip install -r training/requirements.txt

train:
	$(PY) training/train.py

test-py:
	$(PY) -m pytest -q training/tests

test-java:
	cd service && mvn -B -q verify

test: test-py test-java

frontend/node_modules:
	cd frontend && npm ci

test-ui: | frontend/node_modules
	cd frontend && npm run typecheck && npm run lint && npm run format:check && npm test && npm run build

test-browser: | frontend/node_modules
	cd frontend && npx playwright install chromium && npm run e2e

test-integration:
	cd service && DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
		mvn -B verify -Pintegration

build:
	cd service && mvn -B -q -DskipTests package

run: build
	java -jar $(JAR) --spring.profiles.active=demo

services:
	docker compose up --detach --wait postgres redis kafka keycloak

run-platform: build
	$(SIGN_IN) DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
	FRAUD_KAFKA_NOTIFIER_ENABLED=false FRAUD_KAFKA_RESOLUTIONS_ENABLED=false \
		java -jar $(JAR) --spring.profiles.active=demo

run-worker: build
	$(SIGN_IN) DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
	FRAUD_KAFKA_RELAY_ENABLED=false PORT=8081 java -jar $(JAR)

demo:
	bash scripts/demo.sh

load-check:
	$(PY) scripts/load_check.py --requests 5000 --concurrency 16

realm:
	$(PY) ../../../shared/sign-in-gateway/keycloak/make_realm.py sign-in/sign-in.json

ui-dev: | frontend/node_modules
	cd frontend && npm start

docker-build:
	docker build -t realtime-fraud-decisioning:local .
	docker build -t realtime-fraud-decisioning-ui:local frontend
	docker build -t sign-in-gateway:local ../../../shared/sign-in-gateway
	docker build -t sign-in-keycloak:local ../../../shared/sign-in-gateway/keycloak

docker-up:
	docker compose up --build

k8s-local: docker-build
	kind load docker-image realtime-fraud-decisioning:local realtime-fraud-decisioning-ui:local sign-in-gateway:local \
		sign-in-keycloak:local --name $(KIND_CLUSTER)
	kubectl --context kind-$(KIND_CLUSTER) create namespace identity --dry-run=client -o yaml \
		| kubectl --context kind-$(KIND_CLUSTER) apply -f -
	kubectl --context kind-$(KIND_CLUSTER) -n identity create configmap realm-fraud-decisioning --dry-run=client -o yaml \
		--from-file=fraud-decisioning.json=sign-in/realm-local.json | kubectl --context kind-$(KIND_CLUSTER) apply -f -
	kubectl --context kind-$(KIND_CLUSTER) apply -k ../../../shared/sign-in-gateway/k8s/keycloak/overlays/local
	kubectl --context kind-$(KIND_CLUSTER) apply -k k8s/overlays/local

clean:
	cd service && mvn -B -q clean
