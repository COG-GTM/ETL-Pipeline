from src.pipeline_generator import PipelineBuilder
from src.pipeline_generator.pipeline_builder import PipelineStep


def _inputs():
    profiles = [
        {"source": "data/customers.csv", "format": "csv", "row_count": 10, "columns": {"customer_id": {}, "name": {}}},
        {"source": "data/Big Orders.json", "format": "json", "row_count": 200000, "columns": {"customer_id": {}, "order_key": {}}},
        {"source": "data/ship.xml", "format": "xml", "row_count": 5, "columns": {"order_key": {}}},
    ]
    quality = [
        {"source": "data/customers.csv", "overall_score": 72.5, "grade": "C", "recommendations": [
            "Address missing values in 'email' - consider imputation",
            "Remove or investigate duplicate rows",
            "Add email validation at ingestion point",
            "Standardize phone number format",
            "Investigate negative values in 'price'",
            "Review outliers in 'qty'",
        ]},
        {"source": "data/ship.xml", "overall_score": 100, "grade": "A", "recommendations": []},
    ]
    target = {"schema_type": "star_schema", "fact_table": {"name": "fact_orders"},
              "dimension_tables": [{"name": "dim_customers"}]}
    return profiles, quality, target


def test_generate_pipeline_from_sources():
    builder = PipelineBuilder()
    config = builder.generate_pipeline_from_sources(*_inputs())
    steps = {s["name"]: s for s in config["steps"]}

    assert config["total_steps"] == len(config["steps"]) == 10
    assert steps["extract_customers"]["config"]["strategy"] == "full_load"
    assert steps["extract_big_orders"]["config"]["strategy"] == "chunked"
    assert steps["extract_big_orders"]["config"]["chunk_size"] == 10000
    assert steps["validate_customers"]["config"]["quality_grade"] == "C"
    assert sorted(steps["clean_customers"]["config"]["operations"]) == sorted([
        "fill_missing_values", "remove_duplicates", "validate_email_format",
        "standardize_phone_format", "handle_negative_values", "cap_outliers",
    ])
    assert "clean_ship" not in steps
    assert steps["consolidate_sources"]["config"]["join_keys"] == ["customer_id", "order_key"]
    assert steps["transform_to_target"]["config"]["dimension_tables"] == ["dim_customers"]
    assert [s["name"] for s in config["steps"]][-2:] == ["load_to_target", "post_load_validation"]
    assert config["execution_config"]["parallelism"] == 3


def test_single_source_without_target_skips_consolidation():
    config = PipelineBuilder().generate_pipeline_from_sources(
        [{"source": "a.csv", "row_count": 1, "columns": {}}], [], {}
    )
    assert [s["type"] for s in config["steps"]] == ["extract", "load", "validate"]
    assert config["execution_config"]["parallelism"] == 1


def test_generate_pipeline_code_is_valid_python():
    builder = PipelineBuilder()
    builder.generate_pipeline_from_sources(*_inputs())
    code = builder.generate_pipeline_code()
    compile(code, "<generated>", "exec")
    assert 'self.dataframes["customers"] = pd.read_csv("data/customers.csv")' in code
    assert 'self.dataframes["big_orders"] = pd.read_json("data/Big Orders.json")' in code
    assert "# Extract from xml source: data/ship.xml" in code
    assert "# Transform: " in code
    assert "# Apply target model transformations" in code
    assert "        self._load_to_target()" in code


def test_generate_report():
    builder = PipelineBuilder()
    assert builder.generate_report() == "No pipeline generated yet."
    builder.generate_pipeline_from_sources(*_inputs())
    report = builder.generate_report()
    assert "Total Steps: 10" in report
    assert ">> Step 1: extract_customers [EXTRACT]" in report
    assert "<< Step 9: load_to_target [LOAD]" in report
    assert "Retries: 3 (backoff: 30s)" in report
    assert "operations:" not in report


def test_pipeline_step_to_dict():
    step = PipelineStep("s", "load", {"a": 1})
    assert step.to_dict() == {"name": "s", "type": "load", "config": {"a": 1}, "status": "pending",
                              "duration_ms": 0, "error": None}
