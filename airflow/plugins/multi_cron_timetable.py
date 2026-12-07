from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING
import pendulum
from croniter import croniter

from airflow.plugins_manager import AirflowPlugin
from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable


class MultiCronTriggerTimetable(Timetable):
    """
    Timetable allowing DAG execution across multiple cron expressions.
    Example: ['45 3 * * *', '30 7 * * *'] -> Triggers at 10:45 (03:45 UTC) and 14:30 (07:30 UTC) daily.
    """

    def __init__(self, crons: list[str], timezone: str = "UTC") -> None:
        self.crons = crons
        self.timezone = timezone

    def serialize(self) -> dict:
        return {"crons": self.crons, "timezone": self.timezone}

    @classmethod
    def deserialize(cls, data: dict) -> "MultiCronTriggerTimetable":
        return cls(data["crons"], data.get("timezone", "UTC"))

    @property
    def summary(self) -> str:
        return f"MultiCron: {', '.join(self.crons)} ({self.timezone})"

    def infer_manual_data_interval(self, *, run_after: pendulum.DateTime) -> DataInterval:
        return DataInterval.exact(run_after)

    def next_dagrun_info(
        self,
        *,
        last_automated_data_interval: DataInterval | None,
        restriction: TimeRestriction,
    ) -> DagRunInfo | None:
        if restriction.earliest is None:
            return None

        tz = pendulum.timezone(self.timezone)

        if last_automated_data_interval is not None:
            start = last_automated_data_interval.end.in_timezone(tz)
        else:
            start = max(restriction.earliest.in_timezone(tz), pendulum.now(tz))

        candidates = []
        for cron_expr in self.crons:
            dt_start = datetime.fromtimestamp(start.timestamp(), tz=start.tzinfo)
            cron = croniter(cron_expr, dt_start)
            next_dt = cron.get_next(datetime)
            candidates.append(pendulum.instance(next_dt).in_timezone(tz))

        if not candidates:
            return None

        earliest_next = min(candidates)

        if restriction.latest is not None and earliest_next > restriction.latest:
            return None

        return DagRunInfo.exact(earliest_next)


class MultiCronPlugin(AirflowPlugin):
    name = "multi_cron_plugin"
    timetables = [MultiCronTriggerTimetable]
