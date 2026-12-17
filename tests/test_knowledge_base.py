import json
import os

from src.domain_learner import DomainKnowledgeBase
from src.profiler import SourceProfiler


def _profiles(sample_path):
    profiler = SourceProfiler()
    return [profiler.profile_auto(sample_path("csv", f"{n}.csv")) for n in ("customers", "transactions", "products")]


def test_learn_from_sample_profiles(tmp_path, sample_path):
    kb = DomainKnowledgeBase(storage_dir=str(tmp_path / "kb"))
    assert os.path.isdir(tmp_path / "kb")
    knowledge = kb.learn_from_profiles(_profiles(sample_path))

    assert knowledge["domain"] == "e-commerce"
    assert set(knowledge["entities"]) == {"customers", "transactions", "products"}
    rel_cols = {(r["join_column"], r["entity_a"], r["entity_b"]) for r in knowledge["relationships"]}
    assert ("customer_id", "customers", "transactions") in rel_cols
    assert ("product_id", "transactions", "products") in rel_cols
    assert knowledge["glossary"]["loyalty_tier"] == "Customer loyalty program classification level"

    rules = {(r["column"], r["type"]) for r in knowledge["business_rules"]}
    assert ("total_amount", "validation") in rules
    assert ("unit_price", "constraint") in rules
    assert ("customer_id", "constraint") in rules
    assert ("email", "format") in rules


def test_infer_domain_variants(tmp_path):
    kb = DomainKnowledgeBase(storage_dir=str(tmp_path))
    ent = lambda *cols: {"t": {"attributes": {c: {} for c in cols}}}
    assert kb._infer_domain(ent("foo", "bar")) == "general"
    assert kb._infer_domain(ent("patient_id", "diagnosis", "provider")) == "healthcare"
    assert kb._infer_domain(ent("account_id", "balance", "loan")) == "finance"
    assert kb._infer_domain(ent("carrier", "tracking", "freight")) == "logistics"


def test_detect_patterns(tmp_path):
    kb = DomainKnowledgeBase(storage_dir=str(tmp_path))
    patterns = kb._detect_patterns([
        {"source": "a", "summary": {"duplicate_rows": 2, "null_percentage": 25}},
        {"source": "b", "summary": {"duplicate_rows": 0, "null_percentage": 1}},
    ])
    assert [p["pattern"] for p in patterns] == ["duplicate_data", "sparse_data"]
    assert all(p["source"] == "a" for p in patterns)


def test_save_and_report(tmp_path, sample_path):
    kb = DomainKnowledgeBase(storage_dir=str(tmp_path))
    kb.learn_from_profiles(_profiles(sample_path) + [
        {"source": "dups.csv", "row_count": 2, "summary": {"duplicate_rows": 1, "null_percentage": 50}, "columns": {}},
    ])
    path = kb.save_knowledge()
    assert path == os.path.join(str(tmp_path), "domain_knowledge.json")
    with open(path) as f:
        assert json.load(f)["domain"] == "e-commerce"

    report = kb.generate_report()
    assert "Inferred Domain: e-commerce" in report
    assert "DISCOVERED ENTITIES (4):" in report
    assert "customers <--[customer_id]--> transactions" in report
    assert "INFERRED BUSINESS RULES" in report
    assert "DOMAIN GLOSSARY" in report
    assert "[duplicate_data] Source contains 1 duplicate rows" in report
