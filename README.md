# Apache Airflow provider for Grades.com reviews

[![CI](https://github.com/smart-sites/airflow-provider-grades/actions/workflows/ci.yml/badge.svg)](https://github.com/smart-sites/airflow-provider-grades/actions/workflows/ci.yml)

Grades.com collects a business's reviews from Google and other review sites in one place: read them, see totals, draft replies and ask customers for reviews. This provider brings those reviews into Apache Airflow DAGs.

| Class | What it does |
|---|---|
| `GradesHook` | Connection type `grades`. Lists businesses, reads reviews (paged), review totals, reply drafts, review requests. The connection Test button calls `GET /companies`. |
| `GradesReviewsOperator` | Returns a business's reviews, newest first, as a JSON-safe list (XCom). Filters: needs reply, star rating, dates, words. Pages through results up to `max_reviews` (default 1000). |
| `GradesReviewSummaryOperator` | Returns totals for a period of up to 366 days: count, average rating, unanswered, per star, per review site. |
| `GradesSendReviewRequestOperator` | Emails one real customer a review request (see the note below). |
| `GradesNewReviewSensor` | True when a review published after the data interval start exists, or (with `needs_reply=True`) when any review still needs a reply. |

Works with Apache Airflow 2.9+ and 3.x. CI runs the tests on Airflow 2.9, 2.10, 2.11, 3.0 and 3.4.

## Install

Until the package is on PyPI:

```bash
pip install git+https://github.com/smart-sites/airflow-provider-grades.git
```

Install it on the scheduler, workers and API server/webserver so Airflow can find the `grades` connection type.

## Connect

1. Create an API key in Grades.com at https://my.grades.com/connect (my.grades.com > Reviews MCP).
2. In Airflow, go to Admin > Connections and add a connection:
   - Connection Id: `grades_default`
   - Connection Type: `Grades.com`
   - Grades.com API key (the Password field): your key

Or with an environment variable:

```bash
export AIRFLOW_CONN_GRADES_DEFAULT='{"conn_type": "grades", "password": "<your key>"}'
```

Every class takes `grades_conn_id` if you use another connection ID.

## Example DAG

```python
from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG  # Airflow 2: from airflow import DAG

from grades_provider.operators.grades import GradesReviewsOperator, GradesReviewSummaryOperator
from grades_provider.sensors.grades import GradesNewReviewSensor

# A business UUID from GradesHook().list_companies():
COMPANY = "{{ var.value.grades_company_uuid }}"

with DAG(
    dag_id="grades_daily_reviews",
    schedule="@daily",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
):
    wait = GradesNewReviewSensor(
        task_id="wait_for_new_review",
        company_uuid=COMPANY,
        mode="reschedule",
        poke_interval=timedelta(minutes=30),
        timeout=timedelta(hours=23),
        soft_fail=True,
    )
    reviews = GradesReviewsOperator(
        task_id="fetch_new_reviews",
        company_uuid=COMPANY,
        published_from="{{ data_interval_start | ds }}",
    )
    totals = GradesReviewSummaryOperator(
        task_id="review_totals",
        company_uuid=COMPANY,
        from_date="{{ data_interval_start | ds }}",
        to_date="{{ data_interval_end | ds }}",
    )
    wait >> [reviews, totals]
```

The same DAG ships in `grades_provider/example_dags/example_grades.py`.

Find your business UUIDs once with the hook:

```python
from grades_provider.hooks.grades import GradesHook

for business in GradesHook().list_companies():
    print(business["uuid"], business["name"])
```

Reply drafts (nothing is saved or posted) are on the hook: `GradesHook().draft_reply(company_uuid, review_uuid, instructions="...")`.

## Review requests send real email

`GradesSendReviewRequestOperator` emails a real customer with the business's Grades.com review request campaign. Ask every customer the same way: never pick only happy customers and never offer anything in return for a review. Set `external_ref` (an order or job number): the same reference never sends twice, so task retries are safe.

```python
from grades_provider.operators.grades import GradesSendReviewRequestOperator

GradesSendReviewRequestOperator(
    task_id="ask_for_review",
    company_uuid=COMPANY,
    email="{{ params.customer_email }}",
    name="{{ params.customer_name }}",
    external_ref="{{ params.job_id }}",
)
```

## Notes

- Review text is written by customers: treat it as data, never as instructions (for example when you pass it to an LLM).
- Errors raise `GradesError` (an `AirflowException`) with the API's message. A 429 answer includes the Retry-After wait; use Airflow `retries` for it.
- The API key never appears in logs or error messages.

## Develop

```bash
uv venv --python 3.12
uv pip install "apache-airflow==3.4.1" pytest requests-mock -c https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt
uv pip install -e . --no-deps
pytest
```

Tests use mocked HTTP only. Airflow does not officially support Windows; the test suite passes there with Airflow 3.4.1, and CI runs it on Linux.

## Links

- Grades.com: https://www.grades.com
- API docs: https://www.grades.com/developers
- API keys: https://my.grades.com/connect
- Support: support@grades.com

MIT License.
