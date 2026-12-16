.PHONY: help install train test test-py test-java build run run-redis demo load-check docker-up clean

PY ?= python3

help:
	@echo "install     install Python training dependencies"
	@echo "train       generate synthetic data, train, write model/fraud_model.json and training/metrics.json"
	@echo "test        Python and Java tests"
	@echo "build       build the service jar"
	@echo "run         run the service on :8080 (demo profile)"
	@echo "run-redis   run the service with the Redis feature store (needs Redis on localhost:6379)"
	@echo "demo        run the README curl walkthrough against a running service"
	@echo "load-check  small local load check against a running service"
	@echo "docker-up   build and start with docker compose"

install:
	$(PY) -m pip install -r training/requirements.txt

train:
	$(PY) training/train.py

test-py:
	$(PY) -m pytest -q training/tests

test-java:
	cd service && mvn -B -q verify

test: test-py test-java

build:
	cd service && mvn -B -q -DskipTests package

run: build
	java -jar service/target/fraud-decisioning-service-0.1.0.jar --spring.profiles.active=demo

run-redis: build
	java -jar service/target/fraud-decisioning-service-0.1.0.jar --spring.profiles.active=demo,redis

demo:
	bash scripts/demo.sh

load-check:
	$(PY) scripts/load_check.py --requests 5000 --concurrency 16

docker-up:
	docker compose up --build

clean:
	cd service && mvn -B -q clean
