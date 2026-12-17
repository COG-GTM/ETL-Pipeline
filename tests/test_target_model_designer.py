from src.model_designer import TargetModelDesigner


def _schema(table, cols):
    return {"detected_table_name": table, "columns": cols}


def _col(name, dtype="VARCHAR(10)", nullable=False, unique=False):
    return {"name": name, "target_dtype": dtype, "nullable": nullable, "is_unique": unique}


def _designer():
    d = TargetModelDesigner()
    d.add_source_schema(_schema("transactions", [
        _col("transaction_id", unique=True), _col("customer_id"), _col("product_id"),
        _col("total_amount", "DECIMAL"), _col("transaction_date", "DATE"),
    ]))
    d.add_source_schema(_schema("customers", [_col("customer_id", unique=True), _col("email", nullable=True)]))
    d.add_source_schema(_schema("products", [_col("sku", unique=True), _col("name")]))
    return d


def test_design_star_schema_with_hint():
    model = _designer().design_star_schema()
    assert model["schema_type"] == "star_schema"
    assert model["fact_table"]["name"] == "fact_transactions"
    assert [d["name"] for d in model["dimension_tables"]] == ["dim_customers", "dim_products"]

    rels = {(r["type"], r["from_column"], r["to_table"], r["to_column"]) for r in model["relationships"]}
    assert ("foreign_key", "customer_id", "dim_customers", "customer_id") in rels
    assert ("inferred_foreign_key", "product_id", "dim_products", "sku") in rels

    aggs = {a["grain"]: a for a in model["aggregation_tables"]}
    assert aggs["daily"]["group_by"] == ["transaction_date", "transaction_id", "customer_id"]
    assert aggs["entity"]["measures"][0]["column"] == "total_amount"


def test_falls_back_to_widest_table_as_fact():
    d = TargetModelDesigner()
    d.add_source_schema(_schema("a", [_col("x")]))
    d.add_source_schema(_schema("b", [_col("x"), _col("y")]))
    model = d.design_star_schema(fact_table_hint="sales")
    assert model["fact_table"]["name"] == "fact_b"
    assert [t["name"] for t in model["dimension_tables"]] == ["dim_a"]
    assert model["aggregation_tables"] == []


def test_empty_designer():
    d = TargetModelDesigner()
    assert d.generate_target_ddl() == "-- No target model designed yet"
    assert d.generate_report() == "No target model designed yet."
    model = d.design_star_schema()
    assert model["fact_table"] is None
    assert model["relationships"] == []
    assert model["aggregation_tables"] == []


def test_generate_target_ddl_includes_scd2_and_audit_columns():
    d = _designer()
    d.design_star_schema()
    ddl = d.generate_target_ddl()
    assert "CREATE TABLE dim_customers (" in ddl
    assert "    dim_customers_sk SERIAL PRIMARY KEY" in ddl
    assert "    customer_id VARCHAR(10) NOT NULL" in ddl
    assert "    email VARCHAR(10)," in ddl
    assert "expiry_date DATE DEFAULT '9999-12-31'" in ddl
    assert "    etl_batch_id VARCHAR(50)" in ddl
    assert "-- Relationship: fact_transactions.customer_id -> dim_customers.customer_id (many_to_one)" in ddl
    assert "-- Aggregation Table: agg_transactions_daily (grain: daily)" in ddl


def test_generate_report():
    d = _designer()
    d.design_star_schema()
    report = d.generate_report()
    assert "FACT TABLE: fact_transactions" in report
    assert "DIMENSION TABLES (2):" in report
    assert "RELATIONSHIPS (2):" in report
    assert "AGGREGATION TABLES (2):" in report
    assert "total_amount: SUM, AVG, COUNT" in report
