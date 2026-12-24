"""Imports that moved between Airflow 2.9+ and Airflow 3.x."""

try:  # Airflow 3.1+
    from airflow.sdk import BaseHook
except ImportError:  # Airflow 2.9 - 3.0
    from airflow.hooks.base import BaseHook

try:  # Airflow 3.0+
    from airflow.sdk import BaseOperator, BaseSensorOperator
except ImportError:  # Airflow 2.9 - 2.11
    from airflow.models import BaseOperator
    from airflow.sensors.base import BaseSensorOperator

from airflow.exceptions import AirflowException

__all__ = ["AirflowException", "BaseHook", "BaseOperator", "BaseSensorOperator"]
