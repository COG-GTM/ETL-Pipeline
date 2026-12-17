from src.profiler import SchemaDetector


def _profile():
    return {
        "source": "data/My-Customers File.csv",
        "columns": {
            "customer_id": {"dtype": "object", "null_count": 0, "unique_percentage": 100.0,
                            "inferred_role": "identifier", "stats": {"max_length": 4}},
            "store_id": {"dtype": "int64", "null_count": 0, "unique_percentage": 40.0},
            "email": {"dtype": "object", "null_count": 1, "unique_percentage": 90.0, "semantic_type": "email"},
            "phone": {"dtype": "object", "null_count": 0, "unique_percentage": 80.0, "semantic_type": "phone"},
            "signup": {"dtype": "object", "null_count": 0, "unique_percentage": 50.0, "semantic_type": "date"},
            "tier": {"dtype": "object", "null_count": 0, "unique_percentage": 10.0,
                     "inferred_role": "categorical", "stats": {"max_length": 6}},
            "score": {"dtype": "float64", "null_count": 2, "unique_percentage": 70.0},
            "blob": {"dtype": "category", "null_count": 0, "unique_percentage": 100.0},
        },
    }


def test_detect_schema_maps_types_and_keys():
    schema = SchemaDetector().detect_schema(_profile())
    cols = {c["name"]: c for c in schema["columns"]}

    assert schema["detected_table_name"] == "my_customers_file"
    assert schema["primary_key_candidates"] == ["customer_id"]
    assert schema["foreign_key_candidates"] == ["store_id"]
    assert schema["indexes_recommended"] == ["tier"]
    assert cols["customer_id"]["target_dtype"] == "VARCHAR(6)"
    assert cols["store_id"]["target_dtype"] == "INTEGER"
    assert cols["score"]["target_dtype"] == "DECIMAL"
    assert cols["blob"]["target_dtype"] == "VARCHAR(255)"
    assert cols["email"] == {**cols["email"], "target_dtype": "VARCHAR(255)", "validation": "email_format"}
    assert cols["phone"]["validation"] == "phone_format"
    assert cols["signup"]["target_dtype"] == "DATE"
    assert cols["email"]["nullable"] is True
    assert cols["blob"]["is_unique"] is True


def test_varchar_length_is_capped():
    detector = SchemaDetector()
    assert detector._map_dtype({"dtype": "object", "stats": {"max_length": 10000}}) == "VARCHAR(4000)"
    assert detector._map_dtype({"dtype": "object", "stats": {"max_length": None}}) == "VARCHAR"


def test_generate_ddl():
    detector = SchemaDetector()
    ddl = detector.generate_ddl(detector.detect_schema(_profile()))
    assert ddl.startswith("CREATE TABLE my_customers_file (")
    assert "    customer_id VARCHAR(6) NOT NULL" in ddl
    assert "    blob VARCHAR(255) NOT NULL UNIQUE" in ddl
    assert "    email VARCHAR(255)," in ddl
    assert "PRIMARY KEY (customer_id)" in ddl
    assert "CREATE INDEX idx_my_customers_file_tier ON my_customers_file (tier);" in ddl


def test_schema_report_lists_keys():
    detector = SchemaDetector()
    report = detector.generate_schema_report(detector.detect_schema(_profile()))
    assert "DETECTED SCHEMA: my_customers_file" in report
    assert "Columns: 8" in report
    assert "Primary Key Candidates: customer_id" in report
    assert "Foreign Key Candidates: store_id" in report
    assert "Recommended Indexes: tier" in report
