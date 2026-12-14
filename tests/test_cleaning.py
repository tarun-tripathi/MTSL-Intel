"""Regression tests for robust cleaning of Excel-inferred column types."""

import sys
import tempfile
import unittest
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from cleaning import clean  # noqa: E402


class BooleanLikeCleaningTests(unittest.TestCase):
    def test_numeric_and_null_values_are_normalised_without_string_accessor_error(self):
        frame = pd.DataFrame({
            "investment_id": [1, 2, 3, 4, 5],
            "investment_category": ["Expansion"] * 5,
            "confirmation_required": [1, 0, 1, 0, None],
        })

        with tempfile.TemporaryDirectory() as temp_dir:
            cleaned, _ = clean(frame, log_path=str(Path(temp_dir) / "cleaning.csv"))

        self.assertEqual(
            cleaned["confirmation_required"].tolist(),
            ["Yes", "No", "Yes", "No", "Unknown"],
        )

    def test_duplicate_audit_logs_only_rows_that_are_removed(self):
        frame = pd.DataFrame({
            "investment_id": [7, 7, 7],
            "investment_category": ["Expansion", "Expansion", "Replacement"],
            "investment_description": ["same", "same", "different"],
        })

        with tempfile.TemporaryDirectory() as temp_dir:
            log_path = Path(temp_dir) / "cleaning.csv"
            cleaned, saved_log = clean(frame, log_path=str(log_path))
            audit = pd.read_csv(saved_log)

        self.assertEqual(len(cleaned), 2)
        duplicate_events = audit[audit["rule"] == "R8_exact_duplicate"]
        self.assertEqual(len(duplicate_events), 1)
        self.assertEqual(duplicate_events.iloc[0]["after"], "dropped")
        self.assertEqual(set(cleaned["investment_category"]), {"Expansion", "Replacement"})


if __name__ == "__main__":
    unittest.main()
