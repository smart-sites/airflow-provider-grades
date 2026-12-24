"""
Example DAG: wait for new Grades.com reviews each day, fetch them and get the day's totals.

Set up a connection first (Admin > Connections, type "Grades.com", API key in
the Password field) with the ID ``grades_default``, and set the Airflow
Variable ``grades_company_uuid`` to a business UUID.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

try:  # Airflow 3.0+
    from airflow.sdk import DAG
except ImportError:  # Airflow 2.9 - 2.11
    from airflow import DAG

from grades_provider.operators.grades import (
    GradesReviewsOperator,
    GradesReviewSummaryOperator,
)
from grades_provider.sensors.grades import GradesNewReviewSensor

COMPANY = "{{ var.value.grades_company_uuid }}"

with DAG(
    dag_id="example_grades_reviews",
    schedule="@daily",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["grades", "reviews"],
) as dag:
    wait_for_review = GradesNewReviewSensor(
        task_id="wait_for_new_review",
        company_uuid=COMPANY,
        mode="reschedule",
        poke_interval=timedelta(minutes=30),
        timeout=timedelta(hours=23),
        soft_fail=True,
    )

    new_reviews = GradesReviewsOperator(
        task_id="fetch_new_reviews",
        company_uuid=COMPANY,
        published_from="{{ data_interval_start | ds }}",
        max_reviews=500,
    )

    summary = GradesReviewSummaryOperator(
        task_id="review_totals",
        company_uuid=COMPANY,
        from_date="{{ data_interval_start | ds }}",
        to_date="{{ data_interval_end | ds }}",
    )

    wait_for_review >> [new_reviews, summary]
