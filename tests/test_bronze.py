from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pendulum

from weather_bronze import target_date


def test_target_date_anchor_example():
    # worked out by hand: a run at midnight IST on the 17th processes the 16th
    assert target_date(pendulum.datetime(2026, 12, 17, tz="Asia/Kolkata")) == "2026-12-16"


def test_target_date_matches_the_ist_calendar_for_every_half_hour_of_two_years():
    ist = ZoneInfo("Asia/Kolkata")
    moment = datetime(2027, 1, 1, tzinfo=ZoneInfo("UTC"))
    end = datetime(2029, 1, 1, tzinfo=ZoneInfo("UTC"))  # 2027 is a normal year, 2028 is a leap year
    while moment < end:
        expected = (moment.astimezone(ist).date() - timedelta(days=1)).isoformat()
        assert target_date(moment) == expected, moment
        moment += timedelta(minutes=30)
