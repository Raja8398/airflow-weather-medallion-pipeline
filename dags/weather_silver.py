import json
from pathlib import Path

import pandas as pd
import pendulum
from airflow.sdk import Asset, dag, task

try:  # the import location differs between Airflow 3.x versions
    from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
except ImportError:
    from airflow.exceptions import AirflowFailException, AirflowSkipException

DATA = Path("/opt/airflow/data")
TIMEZONE = "Asia/Kolkata"
REQUIRED = ["ts", "temperature_2m", "relative_humidity_2m"]

# data quality rules
EXPECTED_HOURS = 24
TEMP_RANGE_C = (-50.0, 60.0)
HUMIDITY_RANGE = (0.0, 100.0)

BRONZE = Asset(name="bronze_asset", uri="file:///opt/airflow/data/bronze")
SILVER = Asset(name="silver_asset", uri="file:///opt/airflow/data/silver")


def clean_hourly(raw: dict) -> pd.DataFrame:
    """Raw API payload -> typed, de-duplicated hourly rows (may be empty)."""
    hourly = raw.get("hourly") or {}
    df = pd.DataFrame(hourly).rename(columns={"time": "ts"})
    if df.empty:
        return df
    df["ts"] = pd.to_datetime(df["ts"])
    return (
        df.dropna(subset=REQUIRED)
        .drop_duplicates("ts")
        .sort_values("ts")
        .reset_index(drop=True)
    )


def validate_hourly(df: pd.DataFrame) -> list[str]:
    """Return a list of problems found. An empty list means the data is good."""
    problems = []
    if len(df) != EXPECTED_HOURS:
        problems.append(f"expected {EXPECTED_HOURS} rows, got {len(df)}")
    temps = df["temperature_2m"]
    if not temps.between(*TEMP_RANGE_C).all():
        problems.append(
            f"temperature outside {TEMP_RANGE_C}: min {temps.min()}, max {temps.max()}"
        )
    humidity = df["relative_humidity_2m"]
    if not humidity.between(*HUMIDITY_RANGE).all():
        problems.append(
            f"humidity outside {HUMIDITY_RANGE}: min {humidity.min()}, max {humidity.max()}"
        )
    return problems


def run_silver(days: list[str], data_dir: Path) -> list[str]:
    """Clean and validate every day first; write files only if all days pass."""
    good: dict[str, pd.DataFrame] = {}
    failures: dict[str, list[str]] = {}
    for ds in days:
        raw = json.loads((data_dir / "bronze" / f"dt={ds}" / "raw.json").read_text())
        df = clean_hourly(raw)
        if df.empty:
            print(f"{ds}: no usable rows yet (the API may lag a few days), skipping")
            continue
        problems = validate_hourly(df)
        if problems:
            failures[ds] = problems
        else:
            good[ds] = df
    if failures:
        raise AirflowFailException(f"Data quality check failed: {failures}")
    if not good:
        raise AirflowSkipException(f"No usable rows for {days}")
    for ds, df in good.items():
        out = data_dir / "silver" / f"dt={ds}" / "weather.parquet"
        out.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(out, index=False)
    return list(good)


@dag(
    dag_id="weather_silver",
    start_date=pendulum.datetime(2026, 12, 1, tz=TIMEZONE),
    schedule=[BRONZE],  # run whenever bronze updates its asset
    catchup=False,
    default_args={"retries": 2},
)
def weather_silver():
    @task(outlets=[SILVER])
    def silver(triggering_asset_events=None, outlet_events=None) -> list[str]:
        days = sorted({e.extra["dt"] for e in triggering_asset_events[BRONZE]})
        written = run_silver(days, DATA)
        outlet_events[SILVER].extra = {"dts": written}
        return written

    silver()


weather_silver()
