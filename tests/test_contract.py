"""Contract tests. These run without Spark, which is the point -- a check
you can only run on a cluster is a check nobody runs before pushing.

    python -m unittest discover -s tests
"""

import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "src"))

from contract import load_contract  # noqa: E402

CONTRACT = load_contract(ROOT / "contracts" / "orders.json")
SAMPLE = [json.loads(line) for line in (ROOT / "sample_data" / "orders.jsonl").read_text().splitlines() if line]


class TestContract(unittest.TestCase):
    def test_extra_columns_are_not_a_failure(self):
        incoming = list(CONTRACT.columns) + ["promo_code"]
        self.assertEqual(CONTRACT.missing_columns(incoming), [])
        self.assertEqual(CONTRACT.unknown_columns(incoming), ["promo_code"])

    def test_missing_promised_column_is_caught(self):
        incoming = [c for c in CONTRACT.columns if c != "customer_id"]
        self.assertEqual(CONTRACT.missing_columns(incoming), ["customer_id"])

    def test_clean_row_passes(self):
        self.assertEqual(CONTRACT.row_violations(SAMPLE[0]), [])

    def test_nullable_discount_is_fine(self):
        self.assertEqual(CONTRACT.row_violations(SAMPLE[1]), [])

    def test_the_bad_sample_rows_fail_for_the_right_reasons(self):
        by_id = {row["order_id"]: CONTRACT.row_violations(row) for row in SAMPLE}
        self.assertTrue(any("gross_amount" in v for v in by_id["o-1005"]))  # negative
        self.assertTrue(any("customer_id is null" in v for v in by_id["o-1006"]))
        self.assertTrue(any("on_hold" in v for v in by_id["o-1007"]))  # new status nobody mentioned

    def test_primary_key_comes_from_the_contract(self):
        # The merge reads this instead of hardcoding order_id, so the test
        # guards the contract file, not just the code.
        self.assertEqual(CONTRACT.primary_key, ("order_id",))
        self.assertIn("order_id", CONTRACT.required_columns)


if __name__ == "__main__":
    unittest.main()
