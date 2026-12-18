import pendulum
import pytest


@pytest.fixture
def day() -> str:
    """Some recent date as 'YYYY-MM-DD'. The tests only need a valid date, not a specific one."""
    return pendulum.now("Asia/Kolkata").subtract(days=10).to_date_string()


@pytest.fixture
def other_day(day) -> str:
    """The day after `day`, for tests that need two different days."""
    return pendulum.parse(day).add(days=1).to_date_string()
