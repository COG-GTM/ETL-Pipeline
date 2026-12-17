import json

import pytest

from src.consolidator import DataConsolidator


def test_load_csv_json_xml_sources(sample_path):
    dc = DataConsolidator()
    customers = dc.load_source("customers", sample_path("csv", "customers.csv"))
    inventory = dc.load_source("inventory", sample_path("json", "inventory.json"))
    orders = dc.load_source("orders", sample_path("json", "supplier_orders.json"))
    shipping = dc.load_source("shipping", sample_path("xml", "shipping_records.xml"))

    assert "customer_id" in customers.columns
    assert "sku" in inventory.columns
    assert "supplier.id" in orders.columns
    assert {"shipment_id", "destination_city"} <= set(shipping.columns)
    assert shipping["shipment_id"].notna().sum() > 0
    assert [e["format"] for e in dc.lineage] == ["csv", "json", "json", "xml"]
    assert dc.lineage[0]["rows"] == len(customers)


def test_load_json_dict_and_scalar(tmp_path):
    dc = DataConsolidator()
    flat = tmp_path / "flat.json"
    flat.write_text(json.dumps({"a": 1, "b": {"c": 2}}))
    assert list(dc.load_source("flat", str(flat)).columns) == ["a", "b.c"]
    scalar = tmp_path / "scalar.json"
    scalar.write_text("7")
    assert len(dc.load_source("scalar", str(scalar))) == 1


def test_load_unsupported_and_empty_xml(tmp_path):
    dc = DataConsolidator()
    with pytest.raises(ValueError, match="Unsupported format"):
        dc.load_source("x", str(tmp_path / "x.parquet"))
    xml = tmp_path / "empty.xml"
    xml.write_text("<root><a>1</a></root>")
    assert dc.load_source("empty", str(xml)).empty


def test_consolidate_joins_and_tracks_lineage(sample_path):
    dc = DataConsolidator()
    for name in ("transactions", "customers", "products"):
        dc.load_source(name, sample_path("csv", f"{name}.csv"))
    tx_rows = len(dc.sources["transactions"])

    result = dc.consolidate("transactions", [
        {"source": "customers", "on": "customer_id"},
        {"source": "products", "left_on": "product_id", "right_on": "product_id", "how": "left"},
        {"source": "missing", "on": "x"},
    ])

    assert len(result) == tx_rows
    assert {"first_name", "product_name", "unit_price_products"} <= set(result.columns)
    assert dc.consolidated is result
    actions = [e["action"] for e in dc.lineage]
    assert actions[-5:] == ["start_consolidation", "join", "join", "skip_join", "consolidation_complete"]
    skip = next(e for e in dc.lineage if e["action"] == "skip_join")
    assert skip["reason"] == "source not loaded"

    summary = dc.get_consolidation_summary()
    assert summary["consolidated_shape"]["rows"] == tx_rows
    assert summary["sources_loaded"]["customers"]["columns"] == len(dc.sources["customers"].columns)

    report = dc.generate_report()
    assert "DATA CONSOLIDATION REPORT" in report
    assert "customers" in report


def test_consolidate_requires_primary_source():
    with pytest.raises(ValueError, match="Primary source 'nope' not loaded"):
        DataConsolidator().consolidate("nope", [])


def test_summary_before_consolidation():
    summary = DataConsolidator().get_consolidation_summary()
    assert summary == {"sources_loaded": {}, "consolidated_shape": None, "lineage": []}
