from pathlib import Path

import pendulum
import requests
from airflow.sdk import Asset, dag, task

DATA = Path("/opt/airflow/data")
LAT, LON = 28.61, 77.21  # change to your city
TIMEZONE = "Asia/Kolkata"

BRONZE = Asset(name="bronze_asset", uri="file:///opt/airflow/data/bronze")


def target_date(logical_date) -> str:
    """The day that just ended, in IST. We avoid `ds` because it is UTC."""
    when = pendulum.instance(logical_date) if logical_date else pendulum.now(TIMEZONE)
    return when.in_timezone(TIMEZONE).subtract(days=1).to_date_string()


@dag(
    dag_id="weather_bronze",
    start_date=pendulum.datetime(2026, 12, 1, tz=TIMEZONE),
    schedule="@daily",
    catchup=False,
    default_args={"retries": 2},
)
def weather_bronze():
    @task(outlets=[BRONZE])
    def bronze(logical_date=None, outlet_events=None) -> str:
        ds = target_date(logical_date)
        resp = requests.get(
            "https://archive-api.open-meteo.com/v1/archive",
            params={
                "latitude": LAT,
                "longitude": LON,
                "start_date": ds,
                "end_date": ds,
                "hourly": "temperature_2m,relative_humidity_2m",
                "timezone": TIMEZONE,
            },
            timeout=30,
        )
        resp.raise_for_status()
        out = DATA / "bronze" / f"dt={ds}" / "raw.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(resp.text)
        outlet_events[BRONZE].extra = {"dt": ds}  # tell silver which day landed
        return str(out)

    bronze()


weather_bronze()