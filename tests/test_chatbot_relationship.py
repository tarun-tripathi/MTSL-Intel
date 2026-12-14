"""Regression tests for deterministic chatbot category/funding analysis."""

import sys
import unittest
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from chatbot import (  # noqa: E402
    build_chart,
    build_sql,
    generate_insight,
    needs_year,
    normalise,
    parse_intent,
    SCHEMA,
)


class GeminiSchemaPromptTests(unittest.TestCase):
    def test_prompt_includes_canonical_unknown_values_from_validation(self):
        for expected in (
            "'Other', 'Unknown'",
            "'USA', 'Unknown'",
            "'Customer', 'Other', 'Unknown'",
            "'Tangible', 'Intangible', 'Unknown'",
            "'Unknown', 'No L1-L3 Given'",
        ):
            with self.subTest(expected=expected):
                self.assertIn(expected, SCHEMA)


class TopRegionCountTests(unittest.TestCase):
    QUESTION = "Which regions have the highest number of investments? Show the top 5."

    def test_top_regions_by_investment_count_does_not_ask_for_fiscal_year(self):
        q_norm = normalise(self.QUESTION.lower())
        intent = parse_intent(q_norm, self.QUESTION.lower())

        self.assertEqual(intent["intent_type"], "by_region_count")
        self.assertEqual(intent["top_n"], 5)
        self.assertFalse(needs_year(intent))

    def test_top_five_region_insight_lists_every_row_without_false_total_percentage(self):
        frame = pd.DataFrame([
            {"region": "Germany & EE", "investment_count": 2534},
            {"region": "China", "investment_count": 1216},
            {"region": "LATAM", "investment_count": 402},
            {"region": "Iberica", "investment_count": 400},
            {"region": "France & North Africa", "investment_count": 243},
        ])
        answer = generate_insight(
            frame, {"intent_type": "by_region_count"}, self.QUESTION.lower(), "english"
        )

        for region, count in [
            ("Germany & EE", "2,534"),
            ("China", "1,216"),
            ("LATAM", "402"),
            ("Iberica", "400"),
            ("France & North Africa", "243"),
        ]:
            self.assertIn(region, answer)
            self.assertIn(count, answer)

        self.assertNotIn("52.8%", answer)
        self.assertNotIn("4,795 total", answer)
        self.assertNotIn("\\n", answer)

    def test_top_five_regions_sql_is_count_based_and_limited(self):
        q_norm = normalise(self.QUESTION.lower())
        intent = parse_intent(q_norm, self.QUESTION.lower())
        sql, params = build_sql(intent, q_norm, self.QUESTION.lower())

        self.assertIn("COUNT(*) AS investment_count", sql)
        self.assertIn("GROUP BY region", sql)
        self.assertIn("ORDER BY investment_count DESC", sql)
        self.assertTrue(sql.rstrip().endswith("LIMIT 5"))
        self.assertNotIn("investment_budget", sql)
        self.assertEqual(params, {})


class CategoryFundingRelationshipTests(unittest.TestCase):
    QUESTION = (
        "Explain the relationship between investment category and funding source, "
        "and identify any interesting patterns."
    )

    def setUp(self):
        self.q_norm = normalise(self.QUESTION.lower())
        self.intent = parse_intent(self.q_norm, self.QUESTION.lower())

    def test_relationship_question_is_structural_and_needs_no_fiscal_year(self):
        self.assertEqual(self.intent["intent_type"], "category_funding_relationship")
        self.assertFalse(needs_year(self.intent))

    def test_relationship_question_builds_sql_without_gemini_or_budget_tables(self):
        built = build_sql(self.intent, self.q_norm, self.QUESTION.lower())
        self.assertIsNotNone(built)
        sql, params = built
        self.assertIn("FROM investments i", sql)
        self.assertIn("GROUP BY i.investment_category, i.source_of_funding", sql)
        self.assertIn("PARTITION BY i.investment_category", sql)
        self.assertIn("PARTITION BY i.source_of_funding", sql)
        self.assertNotIn("investment_budget", sql)
        self.assertEqual(params, {})

    def test_unknown_funding_question_routes_to_deterministic_distribution(self):
        question = "Why is unknown funding high in EHS?"
        q_norm = normalise(question.lower())
        intent = parse_intent(q_norm, question.lower())

        self.assertEqual(intent["intent_type"], "funding_distribution")
        self.assertEqual(intent["category"], "Environment, Health & Safety (EHS)")
        self.assertFalse(needs_year(intent))

        built = build_sql(intent, q_norm, question.lower())
        self.assertIsNotNone(built)
        sql, params = built
        self.assertIn("FROM investments i", sql)
        self.assertIn("i.source_of_funding", sql)
        self.assertIn("GROUP BY i.investment_category, i.source_of_funding", sql)
        self.assertNotIn("investment_budget", sql)
        self.assertNotIn("WHERE i.investment_category = :category", sql)
        self.assertEqual(params, {})
        
    def test_unknown_funding_insight_compares_category_and_rest_without_claiming_cause(self):
        frame = pd.DataFrame([
            {"investment_category": "Environment, Health & Safety (EHS)", "source_of_funding": "Own",
             "investment_count": 189, "category_pct": 54.94, "funding_pct": 43.0},
            {"investment_category": "Environment, Health & Safety (EHS)", "source_of_funding": "Unknown",
             "investment_count": 151, "category_pct": 43.90, "funding_pct": 10.0},
            {"investment_category": "Environment, Health & Safety (EHS)", "source_of_funding": "Borrowings",
             "investment_count": 4, "category_pct": 1.16, "funding_pct": 4.0},
            {"investment_category": "Others", "source_of_funding": "Own",
             "investment_count": 250, "category_pct": 71.43, "funding_pct": 57.0},
            {"investment_category": "Others", "source_of_funding": "Unknown",
             "investment_count": 100, "category_pct": 28.57, "funding_pct": 6.6},
        ])
        intent = {"intent_type": "funding_distribution", "category": "Environment, Health & Safety (EHS)"}
        answer = generate_insight(frame, intent, "why unknown funding high in ehs", "english")

        self.assertIn("151 of 344", answer)
        self.assertIn("43.9%", answer)
        self.assertIn("28.6%", answer)
        self.assertIn("cannot establish why", answer)
        self.assertIsNone(build_chart(frame, intent))

    def test_cross_tab_uses_table_not_misleading_single_dimension_chart(self):
        frame = pd.DataFrame([
            {"investment_category": "Customer projects new", "source_of_funding": "Own",
             "investment_count": 80, "category_pct": 80.0, "funding_pct": 44.44, "overall_pct": 26.67},
            {"investment_category": "Customer projects new", "source_of_funding": "Unknown",
             "investment_count": 20, "category_pct": 20.0, "funding_pct": 100.0, "overall_pct": 6.67},
            {"investment_category": "Rationalization", "source_of_funding": "Borrowings",
             "investment_count": 40, "category_pct": 40.0, "funding_pct": 100.0, "overall_pct": 13.33},
            {"investment_category": "Rationalization", "source_of_funding": "Own",
             "investment_count": 60, "category_pct": 60.0, "funding_pct": 33.33, "overall_pct": 20.0},
            {"investment_category": "Others", "source_of_funding": "Leasing",
             "investment_count": 50, "category_pct": 50.0, "funding_pct": 100.0, "overall_pct": 16.67},
            {"investment_category": "Others", "source_of_funding": "Own",
             "investment_count": 50, "category_pct": 50.0, "funding_pct": 22.22, "overall_pct": 16.67},
        ])
        answer = generate_insight(
            frame, {"intent_type": "category_funding_relationship"}, self.q_norm, "english"
        )
        self.assertIn("300", answer)
        self.assertIn("Borrowings", answer)
        self.assertIn("Leasing", answer)
        self.assertIn("descriptive associations", answer)
        self.assertIsNone(build_chart(frame, self.intent))


if __name__ == "__main__":
    unittest.main()
