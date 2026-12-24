"""Sensor that waits for new Grades.com reviews."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any

from grades_provider._compat import BaseSensorOperator
from grades_provider.hooks.grades import GradesError, GradesHook


def _to_utc(value: Any, label: str) -> datetime:
    if isinstance(value, datetime):
        moment = value
    else:
        text = str(value or "").strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            moment = datetime.fromisoformat(text)
        except ValueError:
            raise GradesError(f"{label} must be a time such as 2026-12-01T00:00:00Z.") from None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


class GradesNewReviewSensor(BaseSensorOperator):
    """
    Wait until a business has a new review (or a review that needs a reply).

    By default the sensor is true when a review published after ``since`` exists.
    ``since`` defaults to the start of the run's data interval (or the logical
    date when there is no data interval). With ``needs_reply=True`` it is true
    when at least one review still needs a reply.

    :param company_uuid: UUID of the business.
    :param needs_reply: Wait for any review that still needs a reply instead.
    :param since: ISO 8601 time; overrides the data interval start. Templated.
    :param grades_conn_id: Airflow connection ID. Default ``grades_default``.
    """

    template_fields: Sequence[str] = ("company_uuid", "since")

    def __init__(
        self,
        *,
        company_uuid: str,
        needs_reply: bool = False,
        since: str | None = None,
        grades_conn_id: str = GradesHook.default_conn_name,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.company_uuid = company_uuid
        self.needs_reply = needs_reply
        self.since = since
        self.grades_conn_id = grades_conn_id

    def poke(self, context: Any) -> bool:
        hook = GradesHook(grades_conn_id=self.grades_conn_id)
        if self.needs_reply:
            rows, _ = hook.get_reviews_page(self.company_uuid, needs_reply=True, limit=1)
            self.log.info("Reviews that need a reply: %s.", "yes" if rows else "none")
            return bool(rows)

        start = self.since or context.get("data_interval_start") or context.get("logical_date")
        if not start:
            raise GradesError("Set since=..., this run has no data interval start.")
        since = _to_utc(start, "since")
        rows, _ = hook.get_reviews_page(
            self.company_uuid, published_from=since.date().isoformat(), limit=25
        )
        for row in rows:
            published = row.get("published_at")
            if not published:
                continue
            try:
                is_new = _to_utc(published, "published_at") > since
            except GradesError:
                continue
            if is_new:
                self.log.info("New review published at %s.", published)
                return True
        self.log.info("No review published after %s yet.", since.isoformat())
        return False
