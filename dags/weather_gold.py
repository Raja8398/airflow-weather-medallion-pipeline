from pathlib import Path

import pandas as pd
import pendulum
from airflow.sdk import Asset, dag, task

DATA = Path("/opt/airflow/data")
TIMEZONE = "Asia/Kolkata"

SILVER = Asset(name="silver_asset", uri="file:///opt/airflow/data/silver")
GOLD = Asset(name="gold_asset", uri="file:///opt/airflow/data/gold")


def summarize_day(df: pd.DataFrame, ds: str) -> pd.DataFrame:
    """Hourly rows -> one summary row for the day."""
    return pd.DataFrame(
        [
            {
                "dt": ds,
                "hours": len(df),
                "avg_temp": round(df["temperature_2m"].mean(), 2),
                "max_temp": df["temperature_2m"].max(),
                "min_temp": df["temperature_2m"].min(),
                "avg_humidity": round(df["relative_humidity_2m"].mean(), 2),
            }
        ]
    )


def run_gold(days: list[str], data_dir: Path) -> list[str]:
    """Build one summary file per day from the silver files."""
    written = []
    for ds in days:
        silver_path = data_dir / "silver" / f"dt={ds}" / "weather.parquet"
        summary = summarize_day(pd.read_parquet(silver_path), ds)
        out = data_dir / "gold" / f"dt={ds}" / "daily_summary.parquet"
        out.parent.mkdir(parents=True, exist_ok=True)
        summary.to_parquet(out, index=False)
        written.append(ds)
    return written


@dag(
    dag_id="weather_gold",
    start_date=pendulum.datetime(2026, 12, 1, tz=TIMEZONE),
    schedule=[SILVER],  # run whenever silver updates its asset
    catchup=False,
    default_args={"retries": 2},
)
def weather_gold():
    @task(outlets=[GOLD])
    def gold(triggering_asset_events=None, outlet_events=None) -> list[str]:
        # each silver notice carries a list of days: {"dts": ["2026-12-07", ...]}
        days = sorted({d for e in triggering_asset_events[SILVER] for d in e.extra["dts"]})
        written = run_gold(days, DATA)
        outlet_events[GOLD].extra = {"dts": written}
        return written

    gold()


weather_gold()
