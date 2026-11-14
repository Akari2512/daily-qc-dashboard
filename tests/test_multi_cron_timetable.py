import datetime
import pendulum
import pytest
from croniter import croniter


# Helper timetable logic for testing independently of Airflow core
class MultiCronCalculator:
    def __init__(self, crons: list[str], timezone: str = "UTC"):
        self.crons = crons
        self.timezone = timezone

    def get_next_run(self, from_dt: pendulum.DateTime) -> pendulum.DateTime:
        tz = pendulum.timezone(self.timezone)
        start = from_dt.in_timezone(tz)
        candidates = []
        for c in self.crons:
            dt_start = datetime.datetime.fromtimestamp(start.timestamp(), tz=start.tzinfo)
            cron = croniter(c, dt_start)
            candidates.append(pendulum.instance(cron.get_next(datetime.datetime)).in_timezone(tz))
        return min(candidates)


class TestMultiCronTimetable:
    def test_next_run_alternation(self):
        """Verify accurate alternating schedule between 03:45 UTC (10:45 VN) and 07:30 UTC (14:30 VN)"""
        calculator = MultiCronCalculator(["45 3 * * *", "30 7 * * *"], timezone="UTC")

        # 1. Before 03:45 UTC on 2026-11-05 (e.g. 02:00 UTC) -> Next run must be 03:45 same day
        dt1 = pendulum.datetime(2026, 11, 5, 2, 0, 0, tz="UTC")
        next1 = calculator.get_next_run(dt1)
        assert next1.hour == 3
        assert next1.minute == 45
        assert next1.day == 5

        # 2. Right after 03:45 UTC on 2026-11-05 -> Next run must be 07:30 same day
        dt2 = pendulum.datetime(2026, 11, 5, 3, 45, 0, tz="UTC")
        next2 = calculator.get_next_run(dt2)
        assert next2.hour == 7
        assert next2.minute == 30
        assert next2.day == 5

        # 3. Right after 07:30 UTC on 2026-11-05 -> Next run must be 03:45 next day (2026-11-06)
        dt3 = pendulum.datetime(2026, 11, 5, 7, 30, 0, tz="UTC")
        next3 = calculator.get_next_run(dt3)
        assert next3.hour == 3
        assert next3.minute == 45
        assert next3.day == 6

    def test_serialization(self):
        """Verify timetable serialize / deserialize structure inside Airflow container"""
        import subprocess

        cmd = [
            "docker", "exec", "airflow-scheduler",
            "python", "-c",
            """
import sys
sys.path.append('/opt/airflow/plugins')
from multi_cron_timetable import MultiCronTriggerTimetable

crons = ["45 3 * * *", "30 7 * * *"]
tt = MultiCronTriggerTimetable(crons, timezone="UTC")
data = tt.serialize()
assert data["crons"] == crons
assert data["timezone"] == "UTC"

tt_deserialized = MultiCronTriggerTimetable.deserialize(data)
assert tt_deserialized.crons == crons
assert tt_deserialized.timezone == "UTC"
assert "MultiCron" in tt_deserialized.summary
print("Timetable serialization verified successfully")
"""
        ]
        res = subprocess.run(cmd, capture_output=True, text=True)
        assert res.returncode == 0, f"Error serializing timetable: {res.stderr}"
        assert "Timetable serialization verified successfully" in res.stdout
