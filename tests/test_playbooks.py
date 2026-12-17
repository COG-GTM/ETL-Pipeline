import json

import pandas as pd

from demo.playbooks import CrossSystemMergePlaybook, DataOnboardingPlaybook, QualityGatePlaybook


def test_data_onboarding_csv(sample_path):
    playbook = DataOnboardingPlaybook()
    path = sample_path("csv", "customers.csv")
    results = playbook.execute(path)

    steps = results["steps"]
    assert set(steps) == {"discover", "profile", "schema", "quality", "recommendations"}
    assert steps["discover"]["file_extension"] == ".csv"
    assert steps["discover"]["file_size_bytes"] > 0
    assert steps["profile"]["row_count"] == len(pd.read_csv(path))
    assert "customer_id" in steps["schema"]["primary_key_candidates"]
    areas = {r["area"] for r in steps["recommendations"]}
    assert "schema" in areas

    report = playbook.generate_report()
    assert "DATA ONBOARDING REPORT" in report
    assert f"Quality Score: {steps['quality']['overall_score']}/100" in report
    assert "[INFO  ] [schema] Suggested primary key" in report


def test_data_onboarding_json_variants(tmp_path, sample_path):
    playbook = DataOnboardingPlaybook()
    assert playbook.execute(sample_path("json", "inventory.json"))["steps"]["quality"]["total_checks"] > 0

    records = tmp_path / "records.json"
    records.write_text(json.dumps([{"order_id": "O1", "store_id": "S1"}, {"order_id": "O2", "store_id": "S1"}]))
    recs = playbook.execute(str(records))["steps"]["recommendations"]
    assert any(r["area"] == "relationships" and "store_id" in r["recommendation"] for r in recs)

    flat = tmp_path / "flat.json"
    flat.write_text(json.dumps({"a": 1, "b": 2}))
    assert playbook.execute(str(flat))["steps"]["profile"]["row_count"] == 1


def test_data_onboarding_xml_skips_quality_dataframe(sample_path):
    results = DataOnboardingPlaybook().execute(sample_path("xml", "shipping_records.xml"))
    assert results["steps"]["profile"]["row_count"] > 0
    assert results["steps"]["quality"]["total_checks"] == 2


def test_onboarding_recommendations_flag_quality_duplicates_and_nulls():
    recs = DataOnboardingPlaybook()._generate_recommendations(
        {"summary": {"duplicate_rows": 3}, "columns": {"notes": {"null_percentage": 40.0}}},
        {},
        {"overall_score": 55},
    )
    assert [r["area"] for r in recs] == ["data_quality", "deduplication", "completeness"]
    assert recs[0]["priority"] == "high"


def test_quality_gate_approves_clean_data():
    gate = QualityGatePlaybook(min_score=80)
    results = gate.execute(pd.DataFrame({"order_id": ["O1", "O2"], "amount": [1.0, 2.0]}), "orders")
    assert results["gate_passed"] is True
    assert results["decision"] == "APPROVED"
    assert "Decision: APPROVED" in gate.generate_report()


def test_quality_gate_rejects_critical_failures():
    gate = QualityGatePlaybook(min_score=0)
    gate.quality_engine.run_all_checks = lambda df, name: {"overall_score": 99, "critical_failures": 1}
    results = gate.execute(pd.DataFrame(), "x")
    assert results["gate_passed"] is False
    assert results["decision"] == "REJECTED"
    assert "critical" in results["action"]


def test_quality_gate_conditional_and_rejected_scores():
    gate = QualityGatePlaybook(min_score=100, block_on_critical=False)
    gate.quality_engine.run_all_checks = lambda df, name: {"overall_score": 85, "critical_failures": 2}
    assert gate.execute(pd.DataFrame())["decision"] == "CONDITIONAL"
    gate.quality_engine.run_all_checks = lambda df, name: {"overall_score": 50}
    results = gate.execute(pd.DataFrame())
    assert results["decision"] == "REJECTED"
    assert results["quality_grade"] == "F"


def test_cross_system_merge(sample_path):
    merge = CrossSystemMergePlaybook()
    for name in ("transactions", "customers", "products"):
        merge.add_source(name, sample_path("csv", f"{name}.csv"))
    results = merge.execute("transactions", [
        {"source": "customers", "on": "customer_id"},
        {"source": "products", "on": "product_id"},
    ])
    assert results["sources_merged"] == 3
    assert results["output_rows"] == len(pd.read_csv(sample_path("csv", "transactions.csv")))
    assert results["output_columns"] > 9
    assert 0 <= results["quality_score"] <= 100
    assert set(results["consolidation_summary"]["sources_loaded"]) == {"transactions", "customers", "products"}
    report = merge.generate_report()
    assert "Sources Merged: 3" in report
    assert f"Output: {results['output_rows']} rows" in report
