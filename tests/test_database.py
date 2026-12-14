"""Tests for database preparation helpers."""

import json
import sys
import unittest
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from database import _prepare_quarantine  # noqa: E402


class QuarantinePreparationTests(unittest.TestCase):
    def test_each_quarantined_row_gets_its_own_source_payload(self):
        source = pd.DataFrame([
            {
                "investment_id": 17,
                "plant": "Plant A",
                "investment_description": "First rejected row",
                "failure_reason": "V03: company in valid set",
                "quarantined_at": "2026-12-15T10:00:00",
            },
            {
                "investment_id": 17,
                "plant": "Plant B",
                "investment_description": "Second rejected row",
                "failure_reason": "V04: region in valid set",
                "quarantined_at": "2026-12-15T10:00:00",
            },
        ])

        prepared = _prepare_quarantine(source)

        self.assertEqual(len(prepared), 2)
        self.assertEqual(prepared["investment_id"].tolist(), [17, 17])
        self.assertEqual(
            prepared["failure_reason"].tolist(),
            ["V03: company in valid set", "V04: region in valid set"],
        )

        first = json.loads(prepared.loc[0, "raw_data"])
        second = json.loads(prepared.loc[1, "raw_data"])
        self.assertEqual(first["plant"], "Plant A")
        self.assertEqual(first["investment_description"], "First rejected row")
        self.assertEqual(second["plant"], "Plant B")
        self.assertEqual(second["investment_description"], "Second rejected row")
        self.assertNotEqual(prepared.loc[0, "raw_data"], prepared.loc[1, "raw_data"])
        self.assertNotIn("failure_reason", first)
        self.assertNotIn("quarantined_at", first)

    def test_empty_quarantine_returns_expected_columns(self):
        empty = pd.DataFrame(columns=[
            "investment_id", "plant", "failure_reason", "quarantined_at"
        ])

        prepared = _prepare_quarantine(empty)

        self.assertTrue(prepared.empty)
        self.assertEqual(
            list(prepared.columns),
            ["investment_id", "raw_data", "failure_reason"],
        )


if __name__ == "__main__":
    unittest.main()
