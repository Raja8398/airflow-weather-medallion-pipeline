import json

import pandas as pd
import pytest

# import the exception classes from the module itself so they are guaranteed to be the same ones
from weather_silver import (
    AirflowFailException,
    AirflowSkipException,
    clean_hourly,
    run_silver,
    validate_hourly,
)


def make_raw(ds, n=24, nulls=0, temp=20.0, humidity=60.0):
    """Fake API response for the day `ds`, in the same shape as the real one."""
    temps = [temp + i * 0.5 for i in range(n)]
    for i in range(nulls):
        temps[i] = None
    return {
        "hourly": {
            "time": [f"{ds}T{h:02d}:00" for h in range(n)],
            "temperature_2m": temps,
            "relative_humidity_2m": [humidity] * n,
        }
    }


def write_bronze(data_dir, ds, raw):
    path = data_dir / "bronze" / f"dt={ds}" / "raw.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(raw))


# ---------- clean_hourly ----------
def test_clean_hourly_converts_ts_to_datetime(day):
    df = clean_hourly(make_raw(day))
    assert pd.api.types.is_datetime64_any_dtype(df["ts"])


def test_clean_hourly_drops_rows_with_nulls(day):
    assert len(clean_hourly(make_raw(day, nulls=4))) == 20


def test_clean_hourly_removes_duplicate_hours(day):
    raw = make_raw(day)
    raw["hourly"]["time"][1] = raw["hourly"]["time"][0]
    assert len(clean_hourly(raw)) == 23


def test_clean_hourly_sorts_by_time(day):
    raw = make_raw(day, n=3)
    for key in raw["hourly"]:
        raw["hourly"][key].reverse()
    assert clean_hourly(raw)["ts"].is_monotonic_increasing


def test_clean_hourly_handles_empty_payloads():
    assert clean_hourly({}).empty
    assert clean_hourly({"hourly": {}}).empty


# ---------- validate_hourly ----------
def test_validate_accepts_a_good_day(day):
    assert validate_hourly(clean_hourly(make_raw(day))) == []


def test_validate_flags_missing_hours(day):
    problems = validate_hourly(clean_hourly(make_raw(day, nulls=4)))
    assert any("expected 24 rows, got 20" in p for p in problems)


def test_validate_flags_impossible_temperature(day):
    problems = validate_hourly(clean_hourly(make_raw(day, temp=200.0)))
    assert any("temperature" in p for p in problems)


def test_validate_flags_impossible_humidity(day):
    problems = validate_hourly(clean_hourly(make_raw(day, humidity=140.0)))
    assert any("humidity" in p for p in problems)


# ---------- run_silver (uses a temporary folder, never your real data) ----------
def test_run_silver_writes_parquet_for_a_good_day(tmp_path, day):
    write_bronze(tmp_path, day, make_raw(day))
    assert run_silver([day], tmp_path) == [day]
    out = tmp_path / "silver" / f"dt={day}" / "weather.parquet"
    assert len(pd.read_parquet(out)) == 24


def test_run_silver_skips_when_api_returned_only_nulls(tmp_path, day):
    write_bronze(tmp_path, day, make_raw(day, nulls=24))
    with pytest.raises(AirflowSkipException):
        run_silver([day], tmp_path)
    assert not (tmp_path / "silver").exists()


def test_run_silver_fails_on_bad_data_and_writes_nothing(tmp_path, day, other_day):
    write_bronze(tmp_path, day, make_raw(day))  # good day
    write_bronze(tmp_path, other_day, make_raw(other_day, temp=200.0))  # bad day
    with pytest.raises(AirflowFailException):
        run_silver([day, other_day], tmp_path)
    assert not (tmp_path / "silver").exists()  # all or nothing
