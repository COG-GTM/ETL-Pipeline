from unittest import mock

import pandas as pd

from src import extract


def test_connect_to_postgres_passes_credentials():
    with mock.patch.object(extract.psycopg2, "connect", return_value="conn") as connect:
        conn = extract.connect_to_postgres("db", "host", 5432, "user", "pw")
    assert conn == "conn"
    connect.assert_called_once_with(dbname="db", host="host", port=5432, user="user", password="pw")


def test_extract_vehicle_sales_data_parses_dates():
    raw = pd.DataFrame({
        "vin": ["V1", "V2"],
        "sale_date": ["2024-01-15", "not-a-date"],
        "service_date": [None, "2024-02-01"],
    })
    with mock.patch.object(extract, "connect_to_postgres", return_value="conn") as connect, \
            mock.patch.object(extract.pd, "read_sql", return_value=raw) as read_sql:
        df = extract.extract_vehicle_sales_data("db", "h", 1, "u", "p")

    connect.assert_called_once_with("db", "h", 1, "u", "p")
    query, conn = read_sql.call_args.args
    assert conn == "conn"
    assert "COALESCE(sr.service_type, 'Unknown')" in query
    assert pd.api.types.is_datetime64_any_dtype(df["sale_date"])
    assert df["sale_date"].iloc[0] == pd.Timestamp("2024-01-15")
    assert pd.isna(df["sale_date"].iloc[1])
    assert pd.isna(df["service_date"].iloc[0])
