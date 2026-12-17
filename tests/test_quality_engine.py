import pandas as pd

from src.quality import DataQualityEngine
from src.quality.quality_engine import QualityRule


def _rules(report):
    return {r["rule"]: r for r in report["rules"]}


def test_clean_data_scores_a():
    df = pd.DataFrame({"order_id": ["O1", "O2", "O3"], "amount": [1.0, 2.0, 3.0]})
    report = DataQualityEngine().run_all_checks(df, "orders")
    assert report["source"] == "orders"
    assert report["overall_score"] == 100.0
    assert report["grade"] == "A"
    assert report["failed"] == 0
    assert report["recommendations"] == []
    assert _rules(report)["uniqueness_order_id"]["severity"] == "critical"


def test_dirty_data_detects_issues():
    df = pd.DataFrame({
        "customer_id": ["C1", "C1", "C2", "C3", "C4", "C5", "C1"],
        "email": ["a@x.com", "a@x.com", "bad", "c@x.com", "d@x.com", "e@x.com", "a@x.com"],
        "phone": ["555-0101", "555-0101", "5550102", "555-123-4567", "(555) 123-4567", None, "555-0101"],
        "status": ["Done", "Done", "done ", "DONE", "Done", "Done", "Done"],
        "unit_price": [10.0, 10.0, -5.0, 10.0, 11.0, 10.0, 10.0],
        "qty": [1, 1, 1, 1, 1, 1000, 1],
        "order_date": ["2024-01-01", "2024-01-01", "2200-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-01"],
    })
    engine = DataQualityEngine()
    report = engine.run_all_checks(df, "orders")
    rules = _rules(report)

    assert rules["no_duplicate_rows"]["passed"] is False
    assert rules["uniqueness_customer_id"]["details"]["inferred_role"] == "foreign_key"
    assert rules["uniqueness_customer_id"]["passed"] is True
    assert rules["valid_email_email"]["details"]["invalid_count"] == 1
    assert rules["valid_phone_phone"]["details"]["invalid_count"] == 1
    assert rules["completeness_phone"]["severity"] == "error"
    assert rules["non_negative_unit_price"]["details"]["negative_count"] == 1
    assert rules["no_future_dates_order_date"]["details"]["future_date_count"] == 1
    assert rules["outliers_qty"]["details"]["outlier_count"] == 1
    assert rules["whitespace_status"]["details"]["affected_rows"] == 1
    assert rules["completeness_overall"]["passed"] is True

    assert report["grade"] in {"D", "F"}
    assert report["error_failures"] >= 3
    recs = " ".join(report["recommendations"])
    assert "duplicate rows" in recs
    assert "email validation" in recs
    assert "phone number format" in recs
    assert "negative values in 'unit_price'" in recs
    assert "outliers in 'qty'" in recs
    assert "expected duplicates" not in recs


def test_duplicate_primary_key_recommendation():
    engine = DataQualityEngine()
    rule = QualityRule("uniqueness_id", "dup ids", "critical")
    rule.details = {"column": "id", "inferred_role": "primary_key"}
    fk = QualityRule("uniqueness_customer_id", "fk", "info")
    fk.details = {"column": "customer_id", "inferred_role": "foreign_key"}
    missing = QualityRule("completeness_overall", "overall", "error")
    engine.rules = [rule, fk, missing]
    recs = engine._generate_recommendations()
    assert "Fix duplicate IDs in 'id' - this breaks referential integrity" in recs
    assert any("Foreign key 'customer_id'" in r for r in recs)
    assert any("'multiple columns'" in r for r in recs)


def test_consistency_flags_near_duplicate_labels():
    df = pd.DataFrame({"state": ["NY", "NY.", "CA", "CA"]})
    rule = _rules(DataQualityEngine().run_all_checks(df))["consistency_state"]
    assert rule["passed"] is False
    assert ("ny", "ny.") in rule["details"]["potential_inconsistencies"]


def test_score_to_grade_boundaries():
    engine = DataQualityEngine()
    assert [engine._score_to_grade(s) for s in (95, 85, 70, 50, 49.9)] == ["A", "B", "C", "D", "F"]


def test_empty_dataframe():
    report = DataQualityEngine().run_all_checks(pd.DataFrame(), "empty")
    assert report["total_checks"] == 2
    assert report["grade"] == "A"


def test_generate_report_lists_failures(sample_path):
    engine = DataQualityEngine()
    report = engine.run_all_checks(pd.read_csv(sample_path("csv", "transactions.csv")), "transactions")
    text = engine.generate_report(report)
    assert f"QUALITY SCORE: {report['overall_score']}/100  Grade: {report['grade']}" in text
    assert "FAILED CHECKS:" in text
    assert "non_negative_total_amount" in text
    assert "RECOMMENDATIONS:" in text


def test_quality_rule_to_dict():
    rule = QualityRule("r", "desc")
    assert rule.to_dict() == {"rule": "r", "description": "desc", "severity": "warning", "passed": False, "details": {}}
