import json

import pandas as pd
import pytest

from src.profiler import SourceProfiler


def test_profile_customers_csv(sample_path):
    profiler = SourceProfiler()
    path = sample_path("csv", "customers.csv")
    profile = profiler.profile_csv(path)

    df = pd.read_csv(path)
    assert profile["format"] == "csv"
    assert profile["row_count"] == len(df)
    assert profile["column_count"] == len(df.columns)
    assert profile["summary"]["total_cells"] == df.size
    assert profiler.profile_results[path] is profile

    cols = profile["columns"]
    assert cols["customer_id"]["inferred_role"] == "identifier"
    assert cols["email"]["semantic_type"] == "email"
    assert cols["loyalty_tier"]["inferred_role"] == "categorical"
    assert set(cols["loyalty_tier"]["top_values"]) <= {"Gold", "Silver", "Bronze", "Platinum"}
    assert cols["registration_date"]["semantic_type"] == "date"
    assert cols["zip_code"]["stats"]["min"] > 0


def test_profile_column_numeric_stats():
    col = SourceProfiler()._profile_column(pd.Series([1.0, -2.0, 0.0, None]))
    assert col["null_count"] == 1
    assert col["null_percentage"] == 25.0
    assert col["stats"]["negatives"] == 1
    assert col["stats"]["zeros"] == 1
    assert col["stats"]["min"] == -2.0
    assert col["stats"]["max"] == 1.0


def test_profile_column_phone_and_text():
    profiler = SourceProfiler()
    phones = profiler._profile_column(pd.Series(["555-0101", "555-0101", "555-0102"] * 10))
    assert phones["semantic_type"] == "phone"
    assert phones["inferred_role"] == "categorical"
    text = profiler._profile_column(pd.Series([f"note {i}" for i in range(25)] + ["note 0"] * 5))
    assert text["inferred_role"] == "text"


def test_profile_json_list_and_wrapped(tmp_path, sample_path):
    profiler = SourceProfiler()
    inventory = profiler.profile_json(sample_path("json", "inventory.json"))
    assert inventory["format"] == "json"
    assert "sku" in inventory["columns"]

    orders = profiler.profile_json(sample_path("json", "supplier_orders.json"))
    assert orders["row_count"] > 0
    # nested lists are serialized so duplicates/uniques can be computed
    assert "items" in orders["columns"]

    flat = tmp_path / "flat.json"
    flat.write_text(json.dumps({"a": 1, "b": 2}))
    assert profiler.profile_json(str(flat))["row_count"] == 1

    scalar = tmp_path / "scalar.json"
    scalar.write_text("42")
    assert profiler.profile_json(str(scalar))["row_count"] == 1


def test_profile_xml(sample_path):
    profile = SourceProfiler().profile_xml(sample_path("xml", "shipping_records.xml"))
    assert profile["format"] == "xml"
    assert "shipment_id" in profile["columns"]
    assert "destination_city" in profile["columns"]


def test_profile_auto_dispatch_and_unsupported(sample_path, tmp_path):
    profiler = SourceProfiler()
    assert profiler.profile_auto(sample_path("csv", "products.csv"))["format"] == "csv"
    assert profiler.profile_auto(sample_path("api_mock", "returns_api.json"))["format"] == "json"
    assert profiler.profile_auto(sample_path("xml", "shipping_records.xml"))["format"] == "xml"
    with pytest.raises(ValueError, match="Unsupported file format"):
        profiler.profile_auto(str(tmp_path / "data.parquet"))


def test_empty_dataframe_profile():
    profile = SourceProfiler()._profile_dataframe(pd.DataFrame(), "empty", "csv")
    assert profile["summary"]["null_percentage"] == 0
    assert profile["summary"]["duplicate_percentage"] == 0


def test_generate_report(sample_path):
    profiler = SourceProfiler()
    report = profiler.generate_report(profiler.profile_csv(sample_path("csv", "transactions.csv")))
    assert "SOURCE DATA PROFILE REPORT" in report
    assert "Format: CSV" in report
    assert "[total_amount]" in report
    assert "WARNING: 1 negative values detected" in report
    assert "Top Values:" in report
