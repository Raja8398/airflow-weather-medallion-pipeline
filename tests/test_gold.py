import pandas as pd

from weather_gold import run_gold, summarize_day


def make_silver(ds, n=24):
    """Fake silver table for the day `ds`: temperatures 20.0 up to 31.5, humidity always 60."""
    return pd.DataFrame(
        {
            "ts": pd.date_range(ds, periods=n, freq="h"),
            "temperature_2m": [20.0 + i * 0.5 for i in range(n)],
            "relative_humidity_2m": [60.0] * n,
        }
    )


def test_summarize_day_values(day):
    row = summarize_day(make_silver(day), day).iloc[0]
    assert row["dt"] == day
    assert row["hours"] == 24
    assert row["min_temp"] == 20.0
    assert row["max_temp"] == 31.5
    assert row["avg_temp"] == 25.75
    assert row["avg_humidity"] == 60.0


def test_summarize_day_returns_exactly_one_row(day):
    assert len(summarize_day(make_silver(day), day)) == 1


def test_run_gold_writes_one_summary_per_day(tmp_path, day, other_day):
    for ds in [day, other_day]:
        path = tmp_path / "silver" / f"dt={ds}" / "weather.parquet"
        path.parent.mkdir(parents=True)
        make_silver(ds).to_parquet(path, index=False)

    assert run_gold([day, other_day], tmp_path) == [day, other_day]
    out = pd.read_parquet(tmp_path / "gold" / f"dt={other_day}" / "daily_summary.parquet")
    assert out.iloc[0]["max_temp"] == 31.5
