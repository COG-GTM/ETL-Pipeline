import runpy
from unittest import mock

import pandas as pd


def test_main_runs_extract_transform_load(monkeypatch):
    for name, value in {
        "DB_NAME": "etl_db", "DB_HOST": "localhost", "DB_PORT": "5432",
        "DB_USER": "u", "DB_PASSWORD": "p",
        "aws_access_key_id": "test-key", "aws_secret_access_key_id": "test-secret",
    }.items():
        monkeypatch.setenv(name, value)

    raw = pd.DataFrame({"vin": ["A", "A", "B"]})
    with mock.patch("dotenv.load_dotenv"), \
            mock.patch("src.extract.extract_vehicle_sales_data", return_value=raw) as extract, \
            mock.patch("src.load_data_to_s3.df_to_s3") as upload:
        runpy.run_module("main", run_name="__main__")

    extract.assert_called_once_with("etl_db", "localhost", "5432", "u", "p")
    uploaded_df, key, bucket, key_id, secret = upload.call_args.args
    assert list(uploaded_df["vin"]) == ["A", "B"]
    assert key == "auto_oem/etl/vehicle_sales_deduped.csv"
    assert bucket == "cognition-devin"
    assert (key_id, secret) == ("test-key", "test-secret")
