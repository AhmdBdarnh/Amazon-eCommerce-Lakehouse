import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))

from incremental import build_merge_statement


class MergeStatementTests(unittest.TestCase):
    def test_merge_is_null_safe_and_only_updates_changed_rows(self):
        statement = build_merge_statement(
            "demo.gold.ecommerce_summary",
            "merge_source_123",
            ["summary_date", "category"],
            ["summary_date", "category", "orders"],
        )
        self.assertIn("target.category <=> source.category", statement)
        self.assertIn(
            "WHEN MATCHED AND (NOT (target.orders <=> source.orders)) "
            "THEN UPDATE SET *",
            statement,
        )
        self.assertIn("WHEN NOT MATCHED THEN INSERT *", statement)

    def test_rejects_untrusted_identifier(self):
        with self.assertRaises(ValueError):
            build_merge_statement(
                "demo.gold.fact_orders; DROP TABLE demo.gold.fact_orders",
                "merge_source_123",
                ["order_id"],
                ["order_id"],
            )

    def test_requires_a_merge_key(self):
        with self.assertRaises(ValueError):
            build_merge_statement(
                "demo.gold.fact_orders", "merge_source_123", [], ["order_id"]
            )


if __name__ == "__main__":
    unittest.main()
