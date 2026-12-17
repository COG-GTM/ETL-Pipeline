import json
import os

import pytest

from demo import run_demo


def test_is_pii_column():
    assert run_demo.is_pii_column("first_name")
    assert run_demo.is_pii_column("Zip-Code")
    assert run_demo.is_pii_column("contact", "email")
    assert not run_demo.is_pii_column("product_id")


def test_redact_pii_profile_masks_values_without_mutating_input():
    profile = {"columns": {
        "email": {"semantic_type": "email", "top_values": {"a@x.com": 2, "b@x.com": 1}},
        "zip_code": {"stats": {"mean": 1.0, "median": 2.0, "min": 0.0, "max": 3.0, "zeros": 0}},
        "category": {"top_values": {"Books": 3}},
    }}
    redacted = run_demo.redact_pii_profile(profile)
    assert redacted["columns"]["email"]["top_values"] == {"<redacted-1>": 2, "<redacted-2>": 1}
    assert redacted["columns"]["zip_code"]["stats"] == {"zeros": 0}
    assert redacted["columns"]["category"]["top_values"] == {"Books": 3}
    assert profile["columns"]["email"]["top_values"] == {"a@x.com": 2, "b@x.com": 1}


def test_redact_quality_samples():
    report = {"rules": [
        {"details": {"column": "email", "sample_invalid": ["bad@"], "invalid_count": 1}},
        {"details": {"column": "qty", "lower_bound": 1.0}},
        {"details": {}},
    ]}
    redacted = run_demo.redact_quality_samples(report)
    assert redacted["rules"][0]["details"] == {"column": "email", "sample_invalid": "<redacted>", "invalid_count": 1}
    assert redacted["rules"][1]["details"]["lower_bound"] == 1.0
    assert report["rules"][0]["details"]["sample_invalid"] == ["bad@"]


def test_pause_auto_run_skips_input(monkeypatch):
    monkeypatch.setenv("DEMO_AUTO_RUN", "1")
    monkeypatch.setattr(run_demo.time, "sleep", lambda s: None)
    monkeypatch.setattr("builtins.input", lambda *a: pytest.fail("input() should not be called"))
    run_demo.pause()


def test_pause_interactive_waits_for_input(monkeypatch):
    monkeypatch.delenv("DEMO_AUTO_RUN", raising=False)
    prompts = []
    monkeypatch.setattr("builtins.input", prompts.append)
    run_demo.pause("next")
    assert prompts == ["\n  >> next"]


def test_run_demo_end_to_end(monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("DEMO_AUTO_RUN", "1")
    monkeypatch.setattr(run_demo.time, "sleep", lambda s: None)
    monkeypatch.setattr(run_demo, "DEMO_DIR", str(tmp_path))

    run_demo.run_demo()

    out = capsys.readouterr().out
    for phase in range(1, 9):
        assert f"#  PHASE {phase}:" in out
    assert "DEMO COMPLETE" in out
    assert "7 sources auto-profiled" in out
    assert "Domain 'e-commerce' auto-detected" in out
    assert "alice.johnson@email.com" not in out
    assert "555-XXXX" not in out

    with open(os.path.join(tmp_path, "domain_knowledge", "domain_knowledge.json")) as f:
        assert json.load(f)["domain"] == "e-commerce"
