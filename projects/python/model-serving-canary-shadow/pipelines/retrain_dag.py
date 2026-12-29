# Author: Animesh Kumar Dubey

"""Illustrative Airflow DAG: weekly retrain, register, then start shadow.

This file is an example of how the steps in ``pipelines.steps`` map onto Airflow
tasks. Airflow is not a dependency of this repo: the import is guarded, so the module
imports cleanly (and ``dag`` is ``None``) when Airflow is not installed. The same steps
run locally with ``make pipeline``.
"""

from __future__ import annotations

import os
from datetime import datetime

try:  # Airflow 3.x
    from airflow import DAG
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # pragma: no cover
    try:  # Airflow 2.x
        from airflow import DAG
        from airflow.operators.python import PythonOperator
    except ImportError:
        DAG = None
        PythonOperator = None

REGISTRY_DIR = os.getenv("REGISTRY_DIR", "/opt/models/model_registry")
MODEL_NAME = os.getenv("MODEL_NAME", "breast-cancer-classifier")
SERVING_URL = os.getenv("SERVING_URL", "http://model-gateway:8000")
WORK_DIR = os.getenv("RETRAIN_WORK_DIR", "/tmp/retrain")


def _train(**context):
    from pipelines.steps import train_step

    return train_step(os.path.join(WORK_DIR, context.get("run_id", "manual")))


def _register(**context):
    from pipelines.steps import register_step

    trained = context["ti"].xcom_pull(task_ids="train")
    return register_step(trained, REGISTRY_DIR, MODEL_NAME, os.getenv("MLFLOW_TRACKING_URI"),
                         database_url=os.getenv("DATABASE_URL"))


def _start_shadow(**context):
    from pipelines.steps import start_shadow_step

    registered = context["ti"].xcom_pull(task_ids="register")
    return start_shadow_step(
        registered,
        SERVING_URL,
        os.getenv("ADMIN_TOKEN"),
        # a shared gateway keeps its state in Redis and never reads the file
        None if os.getenv("DATABASE_URL") else os.path.join(REGISTRY_DIR, "router_state.json"),
    )


dag = None
if DAG is not None:  # pragma: no cover
    with DAG(
        dag_id="model_retrain_shadow",
        description="Retrain a challenger, register it, and start it in shadow mode",
        schedule="@weekly",
        start_date=datetime(2026, 1, 1),
        catchup=False,
        tags=["ml", "serving"],
    ) as dag:
        train = PythonOperator(task_id="train", python_callable=_train)
        register = PythonOperator(task_id="register", python_callable=_register)
        start_shadow = PythonOperator(task_id="start_shadow", python_callable=_start_shadow)
        train >> register >> start_shadow
