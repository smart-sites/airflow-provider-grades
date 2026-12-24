from datetime import datetime, timezone

import pytest
import requests
from conftest import BASE, COMPANY, REVIEW

from grades_provider import __version__, get_provider_info
from grades_provider.hooks.grades import GradesError, GradesHook
from grades_provider.operators.grades import (
    GradesReviewsOperator,
    GradesReviewSummaryOperator,
    GradesSendReviewRequestOperator,
)
from grades_provider.sensors.grades import GradesNewReviewSensor

REVIEWS_URL = f"{BASE}/companies/{COMPANY}/reviews"


def review(n, published="2026-12-02T10:00:00Z", **extra):
    row = {
        "uuid": f"r{n}",
        "source_name": "Google",
        "rating": 5,
        "author": "A. Customer",
        "text": "Great service.",
        "published_at": published,
        "needs_reply": False,
    }
    row.update(extra)
    return row


# Provider metadata


def test_provider_info():
    info = get_provider_info()
    assert info["package-name"] == "airflow-provider-grades"
    assert info["versions"] == [__version__]
    assert info["connection-types"] == [
        {"connection-type": "grades", "hook-class-name": "grades_provider.hooks.grades.GradesHook"}
    ]


def test_ui_field_behaviour_shows_only_the_key():
    behaviour = GradesHook.get_ui_field_behaviour()
    assert set(behaviour["hidden_fields"]) == {"host", "schema", "login", "port", "extra"}
    assert behaviour["relabeling"]["password"] == "Grades.com API key"


# Hook


def test_headers_and_list_companies(api_key, requests_mock):
    requests_mock.get(f"{BASE}/companies", json={"data": [{"uuid": COMPANY, "name": "Shop"}]})
    assert GradesHook().list_companies() == [{"uuid": COMPANY, "name": "Shop"}]
    sent = requests_mock.last_request.headers
    assert sent["Authorization"] == "Bearer gk_test_abc123"
    assert sent["Accept"] == "application/json"
    assert sent["User-Agent"] == f"airflow-provider-grades/{__version__}"


def test_test_connection_ok(api_key, requests_mock):
    requests_mock.get(f"{BASE}/companies", json={"data": [{"uuid": COMPANY}, {"uuid": "x"}]})
    ok, message = GradesHook().test_connection()
    assert ok is True
    assert "2 business" in message


def test_test_connection_bad_key(api_key, requests_mock):
    requests_mock.get(f"{BASE}/companies", status_code=401, json={"detail": "Invalid API key."})
    ok, message = GradesHook().test_connection()
    assert ok is False
    assert message == "Invalid API key. (Grades.com, error 401)"
    assert "gk_test_abc123" not in message


def test_missing_key(api_key, requests_mock):
    api_key["password"] = ""
    with pytest.raises(GradesError, match="my.grades.com/connect"):
        GradesHook().list_companies()
    assert not requests_mock.called


def test_key_with_spaces_is_refused(api_key, requests_mock):
    api_key["password"] = "gk test"
    with pytest.raises(GradesError):
        GradesHook().list_companies()
    assert not requests_mock.called


def test_rate_limit_message(api_key, requests_mock):
    requests_mock.get(f"{BASE}/companies", status_code=429, headers={"Retry-After": "30"}, json={})
    with pytest.raises(GradesError, match="Try again in 30 seconds"):
        GradesHook().list_companies()


def test_non_json_answer(api_key, requests_mock):
    requests_mock.get(f"{BASE}/companies", status_code=502, text="<html>bad gateway</html>")
    with pytest.raises(GradesError, match="error 502"):
        GradesHook().list_companies()


def test_network_errors(api_key, requests_mock):
    requests_mock.get(f"{BASE}/companies", exc=requests.ConnectTimeout)
    with pytest.raises(GradesError, match="too long"):
        GradesHook().list_companies()
    requests_mock.get(f"{BASE}/companies", exc=requests.ConnectionError)
    with pytest.raises(GradesError, match="Could not reach"):
        GradesHook().list_companies()


def test_bad_company_uuid_never_reaches_the_api(api_key, requests_mock):
    with pytest.raises(GradesError, match="company_uuid"):
        GradesHook().get_reviews_page("../companies")
    assert not requests_mock.called


def test_review_filters_are_sent(api_key, requests_mock):
    requests_mock.get(REVIEWS_URL, json={"data": [review(1)], "meta": {"next_cursor": "c2"}})
    rows, cursor = GradesHook().get_reviews_page(
        COMPANY,
        search="parking",
        needs_reply=True,
        min_rating=1,
        max_rating=3,
        published_from=datetime(2026, 12, 1, 5, tzinfo=timezone.utc),
        published_to="2026-12-31",
        limit=10,
    )
    assert cursor == "c2"
    assert rows[0]["uuid"] == "r1"
    qs = requests_mock.last_request.qs
    assert qs == {
        "s": ["parking"],
        "needs_reply": ["true"],
        "min_rating": ["1"],
        "max_rating": ["3"],
        "published_from": ["2026-12-01"],
        "published_to": ["2026-12-31"],
        "limit": ["10"],
    }


def test_rating_out_of_range(api_key, requests_mock):
    with pytest.raises(GradesError, match="min_rating"):
        GradesHook().get_reviews_page(COMPANY, min_rating=6)


def test_period_stats(api_key, requests_mock):
    url = f"{BASE}/companies/{COMPANY}/stats/period"
    requests_mock.get(url, json={"data": {"total": 4, "average_rating": 4.5, "unanswered": 1}})
    stats = GradesHook().period_stats(COMPANY, "2026-12-01", "2026-12-31")
    assert stats["total"] == 4
    assert requests_mock.last_request.qs == {"from": ["2026-12-01"], "to": ["2026-12-31"]}
    with pytest.raises(GradesError, match="on or before"):
        GradesHook().period_stats(COMPANY, "2026-12-31", "2026-12-01")


def test_draft_reply(api_key, requests_mock):
    url = f"{BASE}/companies/{COMPANY}/reviews/{REVIEW}/reply-draft"
    requests_mock.post(url, json={"data": {"draft": "Thank you!", "needs_review": False}})
    assert GradesHook().draft_reply(COMPANY, REVIEW, "Mention our hours")["draft"] == "Thank you!"
    assert requests_mock.last_request.json() == {"instructions": "Mention our hours"}


# Operators


def test_reviews_operator_pages_until_the_cap(api_key, requests_mock):
    requests_mock.get(
        REVIEWS_URL,
        [
            {"json": {"data": [review(1), review(2)], "meta": {"next_cursor": "c2"}}},
            {"json": {"data": [review(3), review(4)], "meta": {"next_cursor": "c3"}}},
            {"json": {"data": [review(5)], "meta": {"next_cursor": None}}},
        ],
    )
    op = GradesReviewsOperator(task_id="reviews", company_uuid=COMPANY, max_reviews=3, page_size=2)
    result = op.execute(context={})
    assert [r["uuid"] for r in result] == ["r1", "r2", "r3"]
    assert requests_mock.call_count == 2
    second = requests_mock.request_history[1].qs
    assert second["cursor"] == ["c2"]
    assert second["limit"] == ["1"]


def test_reviews_operator_stops_without_cursor(api_key, requests_mock):
    requests_mock.get(REVIEWS_URL, json={"data": [review(1)], "meta": {}})
    op = GradesReviewsOperator(task_id="reviews", company_uuid=COMPANY, needs_reply=True)
    assert len(op.execute(context={})) == 1
    assert requests_mock.call_count == 1
    assert requests_mock.last_request.qs["needs_reply"] == ["true"]
    assert requests_mock.last_request.qs["limit"] == ["100"]


def test_summary_operator(api_key, requests_mock):
    url = f"{BASE}/companies/{COMPANY}/stats/period"
    requests_mock.get(url, json={"data": {"total": 2}})
    op = GradesReviewSummaryOperator(
        task_id="summary", company_uuid=COMPANY, from_date="2026-12-01", to_date="2026-12-02"
    )
    assert op.execute(context={}) == {"total": 2}


def test_send_review_request_operator(api_key, requests_mock):
    url = f"{BASE}/companies/{COMPANY}/review-requests"
    requests_mock.post(
        url,
        json={"data": {"id": 77, "status": "scheduled", "held_message": None}, "meta": {}},
    )
    op = GradesSendReviewRequestOperator(
        task_id="ask",
        company_uuid=COMPANY,
        email="pat@example.com",
        name="Pat",
        external_ref="job-1042",
        delay_minutes=60,
    )
    assert op.execute(context={}) == {
        "request_id": 77,
        "status": "scheduled",
        "existing": False,
        "note": None,
    }
    assert requests_mock.last_request.json() == {
        "contact": {"email": "pat@example.com", "name": "Pat"},
        "channels": ["email"],
        "external_ref": "job-1042",
        "delay_minutes": 60,
    }


def test_send_review_request_rejects_bad_email(api_key, requests_mock):
    op = GradesSendReviewRequestOperator(task_id="ask", company_uuid=COMPANY, email="not-an-email")
    with pytest.raises(GradesError, match="email"):
        op.execute(context={})
    assert not requests_mock.called


def test_send_review_request_reports_existing(api_key, requests_mock):
    url = f"{BASE}/companies/{COMPANY}/review-requests"
    requests_mock.post(url, json={"data": {"id": 5, "status": "sent"}, "meta": {"existing": True}})
    result = GradesHook().send_review_request(COMPANY, "pat@example.com", external_ref="job-1")
    assert result["existing"] is True


# Sensor


def test_sensor_true_when_review_after_interval_start(api_key, requests_mock):
    requests_mock.get(
        REVIEWS_URL,
        json={"data": [review(1, "2026-12-02T10:00:00Z"), review(2, "2026-12-01T08:00:00Z")]},
    )
    sensor = GradesNewReviewSensor(task_id="wait", company_uuid=COMPANY)
    start = datetime(2026, 12, 2, 9, tzinfo=timezone.utc)
    assert sensor.poke({"data_interval_start": start}) is True
    assert requests_mock.last_request.qs["published_from"] == ["2026-12-02"]


def test_sensor_false_when_only_older_reviews(api_key, requests_mock):
    requests_mock.get(REVIEWS_URL, json={"data": [review(1, "2026-12-02T08:59:59+00:00")]})
    sensor = GradesNewReviewSensor(task_id="wait", company_uuid=COMPANY)
    start = datetime(2026, 12, 2, 9, tzinfo=timezone.utc)
    assert sensor.poke({"data_interval_start": start}) is False


def test_sensor_since_overrides_context(api_key, requests_mock):
    requests_mock.get(REVIEWS_URL, json={"data": [review(1, "2026-12-05T00:00:01Z")]})
    sensor = GradesNewReviewSensor(
        task_id="wait", company_uuid=COMPANY, since="2026-12-05T00:00:00Z"
    )
    assert sensor.poke({}) is True


def test_sensor_needs_reply(api_key, requests_mock):
    requests_mock.get(REVIEWS_URL, [{"json": {"data": []}}, {"json": {"data": [review(1)]}}])
    sensor = GradesNewReviewSensor(task_id="wait", company_uuid=COMPANY, needs_reply=True)
    assert sensor.poke({}) is False
    assert sensor.poke({}) is True
    assert requests_mock.last_request.qs == {"needs_reply": ["true"], "limit": ["1"]}


def test_sensor_without_any_start_time(api_key, requests_mock):
    sensor = GradesNewReviewSensor(task_id="wait", company_uuid=COMPANY)
    with pytest.raises(GradesError, match="since"):
        sensor.poke({"data_interval_start": None, "logical_date": None})


# Example DAG


def test_example_dag_imports():
    from grades_provider.example_dags.example_grades import dag

    assert dag.dag_id == "example_grades_reviews"
    assert {t.task_id for t in dag.tasks} == {
        "wait_for_new_review",
        "fetch_new_reviews",
        "review_totals",
    }


def test_airflow_discovers_the_provider():
    from airflow.providers_manager import ProvidersManager

    manager = ProvidersManager()
    assert "airflow-provider-grades" in manager.providers
    hook = manager.hooks.get("grades")
    assert hook is not None
    assert hook.hook_class_name == "grades_provider.hooks.grades.GradesHook"
    assert hook.connection_testable is True
