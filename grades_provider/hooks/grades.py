"""Hook for the Grades.com Reviews API."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import date
from typing import Any

import requests

from grades_provider import __version__
from grades_provider._compat import AirflowException, BaseHook

BASE_URL = "https://app.grades.com/api/v1"
USER_AGENT = f"airflow-provider-grades/{__version__}"
KEY_MESSAGE = (
    "Put a valid Grades.com API key in the Password field of the Grades.com "
    "connection. Create one at https://my.grades.com/connect."
)


class GradesError(AirflowException):
    """A Grades.com error with a message that never contains the API key."""


def uuid_param(value: Any, label: str) -> str:
    """IDs go into the URL path, so only a real UUID is accepted."""
    try:
        return str(uuid.UUID(str(value or "").strip()))
    except ValueError:
        raise GradesError(
            f"{label} must be an ID such as 4b2551e3-0000-4000-8000-000000000000."
        ) from None


def date_param(value: Any, label: str) -> str | None:
    """Accept a date, a datetime or a YYYY-MM-DD string; return YYYY-MM-DD."""
    if value is None or value == "":
        return None
    if isinstance(value, date):
        return value.isoformat()[:10]
    text = str(value).strip()
    try:
        return date.fromisoformat(text[:10]).isoformat()
    except ValueError:
        raise GradesError(f"{label} must be a date such as 2026-12-01.") from None


def int_param(value: Any, label: str, low: int, high: int) -> int | None:
    if value is None or value == "":
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise GradesError(f"{label} must be a number from {low} to {high}.") from None
    if number != number or not low <= number <= high or number != int(number):
        raise GradesError(f"{label} must be a whole number from {low} to {high}.")
    return int(number)


class GradesHook(BaseHook):
    """
    Talk to the Grades.com Reviews API.

    Grades.com collects a business's reviews from Google and other review sites
    in one place. The connection (type ``grades``) keeps the API key in its
    Password field. Create a key at https://my.grades.com/connect.

    :param grades_conn_id: Airflow connection ID. Default ``grades_default``.
    :param timeout: Seconds to wait for each API answer. Default 60.
    """

    conn_name_attr = "grades_conn_id"
    default_conn_name = "grades_default"
    conn_type = "grades"
    hook_name = "Grades.com"

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Show only the API key field in the connection form."""
        return {
            "hidden_fields": ["host", "schema", "login", "port", "extra"],
            "relabeling": {"password": "Grades.com API key"},
            "placeholders": {
                "password": "Create a key at https://my.grades.com/connect",
            },
        }

    def __init__(
        self, grades_conn_id: str = default_conn_name, timeout: int = 60, **kwargs: Any
    ) -> None:
        super().__init__(**kwargs)
        self.grades_conn_id = grades_conn_id
        self.timeout = timeout
        self._api_key: str | None = None

    def __repr__(self) -> str:
        return f"GradesHook(grades_conn_id={self.grades_conn_id!r})"

    def _key(self) -> str:
        if self._api_key is None:
            conn = self.get_connection(self.grades_conn_id)
            self._api_key = (conn.password or "").strip()
        key = self._api_key
        if not key or not key.isascii() or any(c.isspace() for c in key):
            raise GradesError(KEY_MESSAGE)
        return key

    def call(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Send one API request and return the decoded JSON object."""
        key = self._key()
        try:
            response = requests.request(
                method,
                BASE_URL + path,
                params=params,
                json=body,
                headers={
                    "Authorization": f"Bearer {key}",
                    "Accept": "application/json",
                    "User-Agent": USER_AGENT,
                },
                timeout=self.timeout,
                allow_redirects=False,
            )
        except requests.Timeout:
            raise GradesError("Grades.com took too long to answer.") from None
        except requests.RequestException:
            raise GradesError("Could not reach Grades.com.") from None

        try:
            data = response.json()
        except ValueError:
            data = None
        if 200 <= response.status_code < 300:
            if not isinstance(data, dict):
                raise GradesError("Grades.com sent an answer that could not be read.")
            return data

        detail = ""
        if isinstance(data, dict):
            detail = str(data.get("detail") or data.get("title") or "")[:500]
        if response.status_code == 429:
            wait = str(response.headers.get("Retry-After", ""))
            detail = detail or "Too many requests."
            if wait.isdigit():
                detail += f" Try again in {wait} seconds."
        raise GradesError(
            f"{detail or 'The request did not work.'} (Grades.com, error {response.status_code})"
        )

    def test_connection(self) -> tuple[bool, str]:
        """Check the key with GET /companies (used by the Test button)."""
        try:
            count = len(self.list_companies())
        except Exception as err:  # noqa: BLE001 - the UI shows the message
            return False, str(err)
        return True, f"Connected to Grades.com. This key can reach {count} business(es)."

    def list_companies(self) -> list[dict[str, Any]]:
        """Return the businesses (locations) this key can reach."""
        return list(self.call("GET", "/companies").get("data") or [])

    def get_reviews_page(
        self,
        company_uuid: str,
        *,
        search: str | None = None,
        needs_reply: bool = False,
        min_rating: int | None = None,
        max_rating: int | None = None,
        published_from: Any = None,
        published_to: Any = None,
        limit: int = 100,
        cursor: str | None = None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        """Return one page of reviews, newest first, and the next cursor (or None)."""
        company = uuid_param(company_uuid, "company_uuid")
        params: dict[str, Any] = {
            "s": str(search or "").strip()[:100] or None,
            "min_rating": int_param(min_rating, "min_rating", 1, 5),
            "max_rating": int_param(max_rating, "max_rating", 1, 5),
            "published_from": date_param(published_from, "published_from"),
            "published_to": date_param(published_to, "published_to"),
            "limit": int_param(limit, "limit", 1, 100) or 100,
            "cursor": str(cursor or "").strip() or None,
            "needs_reply": "true" if needs_reply else None,
        }
        params = {k: v for k, v in params.items() if v is not None}
        result = self.call("GET", f"/companies/{company}/reviews", params=params)
        next_cursor = (result.get("meta") or {}).get("next_cursor") or None
        return list(result.get("data") or []), next_cursor

    def iter_reviews(
        self, company_uuid: str, *, max_reviews: int = 1000, page_size: int = 100, **filters: Any
    ) -> Iterator[dict[str, Any]]:
        """Yield reviews page by page until there are no more or ``max_reviews`` is reached."""
        cap = int_param(max_reviews, "max_reviews", 1, 100000) or 1000
        seen = 0
        cursor: str | None = None
        while True:
            rows, cursor = self.get_reviews_page(
                company_uuid, limit=min(page_size, cap - seen, 100), cursor=cursor, **filters
            )
            for row in rows:
                yield row
                seen += 1
                if seen >= cap:
                    return
            if not cursor or not rows:
                return

    def period_stats(self, company_uuid: str, from_date: Any, to_date: Any) -> dict[str, Any]:
        """Return review totals for a period of up to 366 days."""
        company = uuid_param(company_uuid, "company_uuid")
        first = date_param(from_date, "from_date")
        last = date_param(to_date, "to_date")
        if not first or not last:
            raise GradesError("Set from_date and to_date, such as 2026-12-01.")
        if first > last:
            raise GradesError("from_date must be on or before to_date.")
        result = self.call(
            "GET", f"/companies/{company}/stats/period", params={"from": first, "to": last}
        )
        return dict(result.get("data") or {})

    def draft_reply(
        self, company_uuid: str, review_uuid: str, instructions: str | None = None
    ) -> dict[str, Any]:
        """Return a suggested reply to one review. Nothing is saved or posted."""
        company = uuid_param(company_uuid, "company_uuid")
        review = uuid_param(review_uuid, "review_uuid")
        wishes = str(instructions or "").strip()
        if len(wishes) > 1000:
            raise GradesError("instructions can have at most 1,000 characters.")
        result = self.call(
            "POST",
            f"/companies/{company}/reviews/{review}/reply-draft",
            body={"instructions": wishes} if wishes else {},
        )
        return dict(result.get("data") or {})

    def send_review_request(
        self,
        company_uuid: str,
        email: str,
        *,
        name: str | None = None,
        external_ref: str | None = None,
        delay_minutes: int | None = None,
    ) -> dict[str, Any]:
        """
        Email one real customer a request to leave a review.

        This sends a real email. Ask every customer the same way: never pick only
        happy customers and never offer anything in return for a review.
        """
        company = uuid_param(company_uuid, "company_uuid")
        address = str(email or "").strip()
        if address.count("@") != 1 or any(c.isspace() for c in address) or len(address) > 254:
            raise GradesError("email must be the customer's email address.")
        contact: dict[str, Any] = {"email": address}
        if customer := str(name or "").strip():
            contact["name"] = customer[:255]
        # Email only: a text message needs the customer's recorded consent.
        body: dict[str, Any] = {"contact": contact, "channels": ["email"]}
        if ref := str(external_ref or "").strip():
            if len(ref) > 100:
                raise GradesError("external_ref can have at most 100 characters.")
            body["external_ref"] = ref
        delay = int_param(delay_minutes, "delay_minutes", 0, 43200)
        if delay:
            body["delay_minutes"] = delay
        result = self.call("POST", f"/companies/{company}/review-requests", body=body)
        data = result.get("data") or {}
        return {
            "request_id": data.get("id"),
            "status": data.get("status"),
            "existing": bool((result.get("meta") or {}).get("existing")),
            "note": data.get("held_message"),
        }
