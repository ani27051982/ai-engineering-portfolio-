.PHONY: help install train test test-py test-java test-integration build run run-platform run-worker demo load-check \
        docker-build docker-up k8s-local clean

PY ?= python3
JAR := service/target/fraud-decisioning-service-0.1.0.jar
# Local services for the platform targets; override on the command line.
DATABASE_URL ?= postgresql://fraud:fraud-local@localhost:5432/fraud
REDIS_URL ?= redis://localhost:6379/2
KAFKA_BOOTSTRAP_SERVERS ?= localhost:9092
# The kind cluster that k8s-local loads the images into (kind create cluster --name fraud).
KIND_CLUSTER ?= fraud

help:
	@echo "install           install Python training dependencies"
	@echo "train             generate synthetic data, train, write model/fraud_model.json and training/metrics.json"
	@echo "test              Python tests and the offline Java build (no services needed)"
	@echo "test-integration  Java integration tests against Postgres, Redis and Kafka (DATABASE_URL, REDIS_URL,"
	@echo "                  KAFKA_BOOTSTRAP_SERVERS); a test whose variable is unset is skipped"
	@echo "build             build the service jar"
	@echo "run               run the service on :8080, everything in memory (demo profile)"
	@echo "run-platform      run the API on :8080 against Postgres, Redis and Kafka (outbox relay on)"
	@echo "run-worker        run the Kafka consumers on :8081 against the same services"
	@echo "demo              run the README curl walkthrough against a running service"
	@echo "load-check        small local load check against a running service"
	@echo "docker-build      build the images realtime-fraud-decisioning:local and realtime-fraud-decisioning-ui:local"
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

test-integration:
	cd service && DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
		mvn -B verify -Pintegration

build:
	cd service && mvn -B -q -DskipTests package

run: build
	java -jar $(JAR) --spring.profiles.active=demo

run-platform: build
	DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
	FRAUD_KAFKA_NOTIFIER_ENABLED=false FRAUD_KAFKA_RESOLUTIONS_ENABLED=false \
		java -jar $(JAR) --spring.profiles.active=demo

run-worker: build
	DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
	FRAUD_KAFKA_RELAY_ENABLED=false PORT=8081 java -jar $(JAR)

demo:
	bash scripts/demo.sh

load-check:
	$(PY) scripts/load_check.py --requests 5000 --concurrency 16

docker-build:
	docker build -t realtime-fraud-decisioning:local .
	docker build -t realtime-fraud-decisioning-ui:local frontend

docker-up:
	docker compose up --build

k8s-local: docker-build
	kind load docker-image realtime-fraud-decisioning:local realtime-fraud-decisioning-ui:local --name $(KIND_CLUSTER)
	kubectl --context kind-$(KIND_CLUSTER) apply -k k8s/overlays/local

clean:
	cd service && mvn -B -q clean
