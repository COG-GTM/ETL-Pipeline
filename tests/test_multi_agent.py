from src.orchestrator import AgentPersona, MultiAgentOrchestrator


def _inputs(score_a=90, score_b=70):
    profiles = [
        {"source": "a.csv", "format": "csv", "row_count": 30000, "column_count": 4, "indexes_recommended": ["x"]},
        {"source": "b.json", "format": "json", "row_count": 100, "column_count": 3},
    ]
    quality = [
        {"source": "a.csv", "overall_score": score_a, "grade": "A", "total_checks": 5, "passed": 5,
         "recommendations": ["r1"]},
        {"source": "b.json", "overall_score": score_b, "grade": "C", "total_checks": 5, "passed": 3,
         "failed": 2, "critical_failures": 1, "recommendations": ["r2", "r3"]},
    ]
    target = {"schema_type": "star_schema", "fact_table": {"name": "fact_a"},
              "dimension_tables": [{"name": "dim_b"}], "relationships": [{}]}
    pipeline = {"total_steps": 4, "execution_config": {"parallelism": 2}, "steps": [
        {"type": "extract", "config": {"format": "csv"}},
        {"type": "transform", "config": {"operations": ["remove_duplicates"]}},
        {"type": "transform", "config": {}},
        {"type": "load", "config": {}},
    ]}
    return profiles, quality, target, pipeline


def _action(agent, name):
    return next(a["details"] for a in agent["actions_taken"] if a["action"] == name)


def test_default_agents():
    orch = MultiAgentOrchestrator()
    assert list(orch.agents) == ["architect", "developer", "qa", "pm"]
    assert all(a.status == "idle" for a in orch.agents.values())


def test_run_orchestrated_workflow():
    orch = MultiAgentOrchestrator()
    result = orch.run_orchestrated_workflow(*_inputs())
    agents = result["agents"]

    assert all(a["status"] == "completed" for a in agents.values())
    assert result["total_events"] == len(result["workflow_log"]) == 10
    assert result["workflow_log"][0]["event"] == "workflow_started"
    assert result["workflow_log"][-1]["event"] == "workflow_completed"

    arch = agents["architect"]
    assert _action(arch, "analyze_sources")["total_rows"] == 30100
    assert _action(arch, "design_target_model")["fact_table"] == "fact_a"
    assert _action(arch, "generate_ddl") == {"tables_created": 2, "indexes_recommended": 1}

    dev = agents["developer"]
    assert _action(dev, "build_extractors")["extractors_built"] == 1
    assert _action(dev, "build_transformations")["operations"] == ["remove_duplicates", "model_transform"]

    qa = agents["qa"]
    assert _action(qa, "quality_summary")["average_quality_score"] == 80.0
    assert _action(qa, "quality_summary")["recommendation_count"] == 3
    assert _action(qa, "sign_off") == {"approved": True, "conditions": []}

    summary = _action(agents["pm"], "executive_summary")
    assert summary["estimated_runtime_minutes"] == 3
    assert summary["risk_assessment"] == "Low"


def test_low_quality_raises_risk_and_blocks_sign_off():
    orch = MultiAgentOrchestrator()
    result = orch.run_orchestrated_workflow(*_inputs(score_a=40, score_b=50))
    qa = result["agents"]["qa"]
    assert _action(qa, "sign_off")["approved"] is False
    assert _action(qa, "sign_off")["conditions"]
    assert _action(result["agents"]["pm"], "executive_summary")["risk_assessment"] == "High"


def test_workflow_without_target_or_reports():
    profiles, _, _, pipeline = _inputs()
    result = MultiAgentOrchestrator().run_orchestrated_workflow(profiles, [], {}, pipeline)
    arch_actions = [a["action"] for a in result["agents"]["architect"]["actions_taken"]]
    assert arch_actions == ["analyze_sources", "review_complete"]
    pm = _action(result["agents"]["pm"], "executive_summary")
    assert pm["target_model_type"] == "N/A"
    assert pm["risk_assessment"] == "High"


def test_reports():
    orch = MultiAgentOrchestrator()
    assert orch.generate_agent_report("ceo") == "Unknown agent: ceo"
    orch.run_orchestrated_workflow(*_inputs())
    agent_report = orch.generate_agent_report("qa")
    assert "AGENT REPORT: Quality Assurance Agent" in agent_report
    assert "Role: QA" in agent_report
    assert "quality_assessment" in agent_report
    orch_report = orch.generate_orchestration_report()
    assert "MULTI-AGENT ORCHESTRATION REPORT" in orch_report
    assert "++ Data Architect Agent" in orch_report
    assert "Data Architect Agent --> " in orch_report


def test_agent_persona_records_actions():
    agent = AgentPersona("A", "role", ["do"])
    agent.record_action("act", {"k": 1})
    d = agent.to_dict()
    assert d["total_actions"] == 1
    assert d["actions_taken"][0]["action"] == "act"
    assert d["status"] == "idle"
