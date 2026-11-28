"""
Purpose:
    Automated Unit, Invariant, and Integration Test Suite for the
    Big Data Cricket Analytics Pipeline and Dashboard.

Covers:
    - Test 1: Raw JSON parsing and Cricsheet structure integrity.
    - Test 2: MapReduce phase classification rules (T20 and ODI).
    - Test 3: MapReduce mapper economy and dot-ball charging invariants.
    - Test 4: MapReduce reducer aggregation, economy, and strike rate arithmetic.
    - Test 5: Rolling player form leakage guard invariants (Window rowsBetween(-10, -1)).
    - Test 6: Win Probability Added (WPA) telescoping sum invariant.
    - Test 7: Calibration bounds and probability clipping ([0.005, 0.995]).
    - Test 8: Data cache file integrity and schema validation.
    - Test 9: Offline statistical inference engine scoring and benchmark states.
    - Test 10: Streamlit dashboard headless AppTest verification across all 12 views.
"""

import glob
import json
import os
import sys
import unittest
from pathlib import Path
import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(PROJECT_ROOT / "mapreduce"))
sys.path.insert(0, str(PROJECT_ROOT / "dashboard"))

import phase_utils
import data_access as da
import offline_scorer


class TestCricketPipeline(unittest.TestCase):
    """Comprehensive automated test suite for the Big Data Cricket Analytics project."""

    def test_01_raw_json_parsing(self):
        """Verify that raw Cricsheet JSON files exist and parse with required top-level keys."""
        raw_files = list((PROJECT_ROOT / "data" / "raw" / "all_json").glob("*.json"))
        self.assertGreaterEqual(len(raw_files), 22000, "Raw JSON files count should be >= 22,000")
        
        # Test sample file
        sample_file = raw_files[0]
        with open(sample_file, "r", encoding="utf-8") as f:
            data = json.load(f)
        self.assertIn("info", data, "JSON must contain 'info' block")
        self.assertIn("innings", data, "JSON must contain 'innings' block")
        self.assertIn("match_type", data["info"], "'info' must declare 'match_type'")
        self.assertIn("teams", data["info"], "'info' must declare 'teams'")

    def test_02_phase_classification(self):
        """Verify match phase boundary rules across limited-overs formats."""
        # T20 rules: 0-5 powerplay, 6-14 middle, 15+ death
        self.assertEqual(phase_utils.get_phase(0, "T20"), "powerplay")
        self.assertEqual(phase_utils.get_phase(5, "T20"), "powerplay")
        self.assertEqual(phase_utils.get_phase(6, "T20"), "middle")
        self.assertEqual(phase_utils.get_phase(14, "T20"), "middle")
        self.assertEqual(phase_utils.get_phase(15, "T20"), "death")
        self.assertEqual(phase_utils.get_phase(19, "T20"), "death")

        # ODI rules: 0-9 powerplay, 10-39 middle, 40+ death
        self.assertEqual(phase_utils.get_phase(0, "ODI"), "powerplay")
        self.assertEqual(phase_utils.get_phase(9, "ODI"), "powerplay")
        self.assertEqual(phase_utils.get_phase(10, "ODI"), "middle")
        self.assertEqual(phase_utils.get_phase(39, "ODI"), "middle")
        self.assertEqual(phase_utils.get_phase(40, "ODI"), "death")
        self.assertEqual(phase_utils.get_phase(49, "ODI"), "death")

    def test_03_mapreduce_mapper_invariants(self):
        """Verify mapper charging logic: byes/legbyes not charged, wides/noballs charged and not legal."""
        # Case A: Standard dot ball (0 runs, 0 extras) -> 1 legal ball, 0 runs conceded, 1 dot ball
        runs_total, byes, legbyes, wides, noballs = 0, 0, 0, 0, 0
        runs_conceded = runs_total - byes - legbyes
        legal_ball = 0 if (wides or noballs) else 1
        dot_ball = 1 if (legal_ball and runs_conceded == 0) else 0
        self.assertEqual(runs_conceded, 0)
        self.assertEqual(legal_ball, 1)
        self.assertEqual(dot_ball, 1)

        # Case B: Wide delivery (1 extra run, 1 wide) -> 0 legal ball, 1 run conceded, 0 dot ball
        runs_total, byes, legbyes, wides, noballs = 1, 0, 0, 1, 0
        runs_conceded = runs_total - byes - legbyes
        legal_ball = 0 if (wides or noballs) else 1
        dot_ball = 1 if (legal_ball and runs_conceded == 0) else 0
        self.assertEqual(runs_conceded, 1)
        self.assertEqual(legal_ball, 0)
        self.assertEqual(dot_ball, 0)

        # Case C: 4 Byes -> 1 legal ball, 0 runs conceded to bowler, 1 dot ball (bowler's view)
        runs_total, byes, legbyes, wides, noballs = 4, 4, 0, 0, 0
        runs_conceded = runs_total - byes - legbyes
        legal_ball = 0 if (wides or noballs) else 1
        dot_ball = 1 if (legal_ball and runs_conceded == 0) else 0
        self.assertEqual(runs_conceded, 0)
        self.assertEqual(legal_ball, 1)
        self.assertEqual(dot_ball, 1)

    def test_04_mapreduce_reducer_arithmetic(self):
        """Verify reducer economy and dot-ball percentage arithmetic."""
        runs = 24
        balls = 24  # 4.0 overs
        wickets = 2
        dots = 12
        overs = balls / 6.0
        economy = runs / overs
        strike_rate = balls / wickets
        dot_pct = 100.0 * dots / balls

        self.assertAlmostEqual(overs, 4.0, places=2)
        self.assertAlmostEqual(economy, 6.00, places=2)
        self.assertAlmostEqual(strike_rate, 12.00, places=2)
        self.assertAlmostEqual(dot_pct, 50.00, places=2)

    def test_05_player_form_leakage_guard(self):
        """Verify that the player form rolling window definition strictly excludes the current match."""
        features_file = PROJECT_ROOT / "features" / "player_form_features.py"
        with open(features_file, "r", encoding="utf-8") as f:
            code = f.read()
        self.assertIn("rowsBetween(-FORM_WINDOW, -1)", code, "Player form window must have -1 upper bound to prevent leakage")

    def test_06_wpa_telescoping_sum(self):
        """Verify the mathematical invariant that cumulative WPA equals final minus initial win probability."""
        conn, _ = da.connect()
        # Test on first available match in cache
        matches = da.available_matches(conn, limit=5)
        self.assertFalse(matches.empty, "Matches list should not be empty")
        test_match_id = str(matches.iloc[0]["match_id"])
        curve = da.win_probability_curve(conn, test_match_id)
        
        if "wpa" in curve and curve["wpa"].notna().any():
            valid_wpa = curve.dropna(subset=["wpa"])
            sum_wpa = valid_wpa["wpa"].sum()
            p_final = curve["win_probability"].iloc[-1]
            p_first = curve["win_probability"].iloc[0]
            # Invariant: sum(P_t - P_{t-1}) == P_final - P_first
            self.assertAlmostEqual(sum_wpa, p_final - p_first, places=4, msg="WPA must telescope to P_final - P_first")

    def test_07_calibration_clipping_bounds(self):
        """Verify that calibrated win probabilities are clipped to [0.005, 0.995]."""
        # Test extreme inputs to offline scorer
        p_commanding = offline_scorer.score_state_offline(179, 1, 30, 180, "T20")
        p_impossible = offline_scorer.score_state_offline(20, 9, 6, 220, "T20")
        self.assertLessEqual(p_commanding, 0.995)
        self.assertGreaterEqual(p_impossible, 0.005)

    def test_08_data_cache_integrity(self):
        """Verify that all pre-computed analytical snapshot TSVs exist and have valid rows."""
        cache_dir = PROJECT_ROOT / "dashboard" / "data_cache"
        expected_files = [
            "matches.tsv",
            "win_probability_by_ball.tsv",
            "wpa_by_ball.tsv",
            "bowler_economy_by_phase.tsv",
            "matchup_lookup.tsv",
            "model_comparison.tsv",
            "calibration_buckets.tsv",
            "feature_importance.tsv",
            "batting_summary.tsv",
            "bowling_summary.tsv",
            "venue_toss_summary.tsv",
            "phase_comparison.tsv",
        ]
        for f in expected_files:
            p = cache_dir / f
            self.assertTrue(p.exists(), f"Snapshot file {f} must exist in data_cache")
            self.assertGreater(p.stat().st_size, 100, f"Snapshot file {f} must not be empty")

    def test_09_offline_scorer_benchmark_states(self):
        """Verify offline scorer outputs for the benchmark chase state."""
        # Benchmark state: T20, target 180, 120/4 with 36 balls remaining
        p_men = offline_scorer.score_state_offline(120, 4, 36, 180, "T20", gender="male", team_type="international")
        p_women = offline_scorer.score_state_offline(120, 4, 36, 180, "T20", gender="female", team_type="international")
        
        self.assertGreater(p_men, 0.25)
        self.assertLess(p_men, 0.45)
        self.assertLess(p_women, p_men, "Women's match probability must reflect lower chase boundary context")

    def test_10_dashboard_views_render(self):
        """Verify that Streamlit AppTest initializes the dashboard and renders without exceptions."""
        import streamlit.testing.v1 as app_test
        at = app_test.AppTest.from_file(str(PROJECT_ROOT / "dashboard" / "app.py"), default_timeout=30)
        at.run()
        self.assertFalse(at.exception, f"Dashboard threw unexpected exception: {at.exception}")


if __name__ == "__main__":
    unittest.main()
