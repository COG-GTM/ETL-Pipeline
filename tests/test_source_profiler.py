import json
import os
import unittest

import pandas as pd

from src.profiler.source_profiler import SourceProfiler

CUSTOMERS_CSV = os.path.join(
    os.path.dirname(__file__), "..", "demo", "sample_data", "csv", "customers.csv"
)


class SourceProfilerPiiTest(unittest.TestCase):
    def setUp(self):
        customers = pd.read_csv(CUSTOMERS_CSV, dtype=str)
        self.sensitive_values = set(customers["email"].dropna()) | set(customers["phone"].dropna())

    def assert_no_sensitive_values(self, text):
        leaked = sorted(v for v in self.sensitive_values if v in text)
        self.assertEqual(leaked, [])

    def test_default_profile_and_report_omit_emails_and_phones(self):
        profiler = SourceProfiler()
        profile = profiler.profile_csv(CUSTOMERS_CSV)

        self.assert_no_sensitive_values(json.dumps(profile, default=str))
        self.assert_no_sensitive_values(profiler.generate_report(profile))
        self.assertFalse(any("top_values" in c for c in profile["columns"].values()))

    def test_opt_in_skips_pii_columns_and_masks_report(self):
        profiler = SourceProfiler(include_top_values=True)
        profile = profiler.profile_csv(CUSTOMERS_CSV)
        columns = profile["columns"]

        self.assert_no_sensitive_values(json.dumps(profile, default=str))
        self.assertNotIn("top_values", columns["email"])
        self.assertNotIn("top_values", columns["phone"])
        self.assertIn("Gold", columns["loyalty_tier"]["top_values"])

        report = profiler.generate_report(profile)
        self.assert_no_sensitive_values(report)
        self.assertNotIn("Gold", report)
        self.assertIn("Top Value Counts (values masked)", report)

        revealed = profiler.generate_report(profile, reveal_top_values=True)
        self.assert_no_sensitive_values(revealed)
        self.assertIn("Gold", revealed)

    def test_opt_in_skips_columns_with_personal_data_names(self):
        df = pd.DataFrame({
            "full_name": ["Test Person A", "Test Person B"] * 5,
            "segment": ["retail", "fleet"] * 5,
        })
        profile = SourceProfiler(include_top_values=True)._profile_dataframe(df, "synthetic", "csv")

        self.assertNotIn("top_values", profile["columns"]["full_name"])
        self.assertIn("top_values", profile["columns"]["segment"])

    def test_opt_in_skips_contact_values_under_neutral_names(self):
        df = pd.DataFrame({
            "contact": ["user1@example.com", "user2@example.com", "555-0000", "n/a"] * 3,
            "callback": ["555-0001", "555-0002", "555-0003"] * 4,
            "visit_day": ["2024-01-01", "2024-01-02", "2024-01-03"] * 4,
        })
        profiler = SourceProfiler(include_top_values=True)
        profile = profiler._profile_dataframe(df, "synthetic", "csv")
        text = json.dumps(profile) + profiler.generate_report(profile, reveal_top_values=True)

        for col in df.columns:
            self.assertNotIn("top_values", profile["columns"][col])
        self.assertNotIn("example.com", text)
        self.assertNotIn("555-000", text)

    def test_numeric_pii_columns_omit_raw_values(self):
        profiler = SourceProfiler()
        profile = profiler.profile_csv(CUSTOMERS_CSV)
        zip_codes = pd.read_csv(CUSTOMERS_CSV, dtype=str)["zip_code"].dropna()
        stats = profile["columns"]["zip_code"]["stats"]

        for key in ("median", "min", "max"):
            self.assertNotIn(key, stats)
        report = profiler.generate_report(profile)
        self.assertEqual([z for z in set(zip_codes) if z in report], [])


if __name__ == "__main__":
    unittest.main()
