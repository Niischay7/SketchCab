"""Load the taxi file for the producer (the only reader of the data file).

    from common.data import load_trips
    trips = load_trips(cfg.data_path, cfg.num_events)
"""
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]

# Spec name (Section 2.1) -> accepted source column names, compared case-insensitively.
ALIASES = {
    "pickup_datetime": ["tpep_pickup_datetime", "lpep_pickup_datetime", "pickup_datetime"],
    "dropoff_datetime": ["tpep_dropoff_datetime", "lpep_dropoff_datetime", "dropoff_datetime"],
    "PULocationID": ["PULocationID", "pickup_location_id"],
    "DOLocationID": ["DOLocationID", "dropoff_location_id"],
    "trip_distance": ["trip_distance"],
    "fare_amount": ["fare_amount"],
    "passenger_count": ["passenger_count"],  # optional
    "payment_type": ["payment_type"],        # optional
}
OPTIONAL = {"passenger_count", "payment_type"}


def load_trips(path, num_events=0):
    """Return the first `num_events` clean trips (0 = all), sorted by pickup time.

    Columns: event_id, pickup_datetime, dropoff_datetime, PULocationID, DOLocationID,
    trip_distance, fare_amount, passenger_count, payment_type.

    event_id = "<yyyy-mm of pickup>-row-<8 digit 0-based row number in the file>". It uses the
    row's position in the original file, so it does not change with num_events or with which
    other rows get dropped. Rows are dropped if either zone is missing, a timestamp is missing
    or unparseable, or dropoff is before pickup. Ties in pickup time keep file order.
    Counts before truncating to num_events: df.attrs["rows_read"] and df.attrs["rows_clean"].
    """
    path = Path(path)
    if not path.is_absolute():
        path = ROOT / path
    if not path.is_file():
        raise FileNotFoundError(f"data file not found: {path}")
    suffixes = "".join(path.suffixes).lower()
    if suffixes.endswith(".parquet"):
        import pyarrow.parquet as pq
        available = pq.ParquetFile(path).schema.names
    elif suffixes.endswith((".csv", ".csv.gz")):
        available = list(pd.read_csv(path, nrows=0).columns)
    else:
        raise ValueError(f"unsupported data file type: {path.name} (use .parquet or .csv)")

    lower = {c.lower(): c for c in available}
    source = {}  # spec name -> actual column in the file
    for name, options in ALIASES.items():
        found = next((lower[o.lower()] for o in options if o.lower() in lower), None)
        if found is None and name not in OPTIONAL:
            raise ValueError(f"{path.name}: no column for {name} (looked for {options})")
        if found is not None:
            source[name] = found

    cols = list(source.values())
    df = pd.read_parquet(path, columns=cols) if suffixes.endswith(".parquet") else pd.read_csv(path, usecols=cols)
    df = df.rename(columns={v: k for k, v in source.items()})
    for name in OPTIONAL - set(df.columns):
        df[name] = pd.NA
    rows_read = len(df)
    df["_row"] = np.arange(rows_read)

    for col in ("pickup_datetime", "dropoff_datetime"):
        df[col] = pd.to_datetime(df[col], errors="coerce")
    for col in ("PULocationID", "DOLocationID"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.dropna(subset=["pickup_datetime", "dropoff_datetime", "PULocationID", "DOLocationID"])
    df = df[df["dropoff_datetime"] >= df["pickup_datetime"]]
    df = df.astype({"PULocationID": "int64", "DOLocationID": "int64"})

    rows_clean = len(df)
    df = df.sort_values(["pickup_datetime", "_row"], kind="stable")
    if num_events > 0:
        df = df.head(num_events)

    df["event_id"] = (df["pickup_datetime"].dt.strftime("%Y-%m") + "-row-"
                      + df["_row"].astype(str).str.zfill(8))
    df = df.drop(columns="_row").reset_index(drop=True)
    df = df[["event_id", *ALIASES]]
    df.attrs["rows_read"] = rows_read
    df.attrs["rows_clean"] = rows_clean
    return df
