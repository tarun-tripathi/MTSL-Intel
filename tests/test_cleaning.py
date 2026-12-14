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


if __name__ == "__main__":
    unittest.main()
