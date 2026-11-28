#!/usr/bin/env python3
"""
Generate pre-aggregated analytical summaries for the extended dashboard views.

Reads from:
  1. notebooks/cache/parsed_2500_42.pkl (real 2,500 matches and 754,345 deliveries)
  2. dashboard/data_cache/bowler_economy_by_phase.tsv (MapReduce output, 33,107 rows)
  3. dashboard/data_cache/matches.tsv (19,703 matches)

Writes to:
  dashboard/data_cache/batting_summary.tsv
  dashboard/data_cache/bowling_summary.tsv
  dashboard/data_cache/venue_toss_summary.tsv
  dashboard/data_cache/phase_comparison.tsv
"""
import os
import pickle
from pathlib import Path
import pandas as pd
import numpy as np

DATA_CACHE = Path(__file__).parent / "data_cache"
NOTEBOOK_CACHE = Path(__file__).parent.parent / "notebooks" / "cache" / "parsed_2500_42.pkl"


def main():
    print(f"Loading {NOTEBOOK_CACHE}...")
    if not NOTEBOOK_CACHE.exists():
        print(f"Error: {NOTEBOOK_CACHE} does not exist.")
        return

    with open(NOTEBOOK_CACHE, "rb") as f:
        matches_df, deliveries_df = pickle.load(f)

    print(f"Loaded {len(matches_df)} matches and {len(deliveries_df)} deliveries.")

    # -------------------------------------------------------------
    # 1. Batting Summary
    # -------------------------------------------------------------
    print("Generating batting summary...")
    # Calculate phase per delivery
    def get_phase(over, match_type):
        if match_type in ("T20", "IT20"):
            return "powerplay" if over < 6 else ("middle" if over < 15 else "death")
        else:
            return "powerplay" if over < 10 else ("middle" if over < 40 else "death")

    deliveries_df["phase"] = [
        get_phase(o, mt) for o, mt in zip(deliveries_df["over"], deliveries_df["match_type"])
    ]

    batting = deliveries_df.groupby(["batter", "batter_id"]).agg(
        matches=("match_id", "nunique"),
        runs=("runs_batter", "sum"),
        balls=("extra_wides", lambda w: (w == 0).sum()),
        fours=("runs_batter", lambda r: (r == 4).sum()),
        sixes=("runs_batter", lambda r: (r == 6).sum()),
        dismissals=("player_out", lambda p: p.notna().sum()),
        dots=("runs_total", lambda r: (r == 0).sum()),
    ).reset_index()

    batting["strike_rate"] = np.where(batting["balls"] > 0, batting["runs"] * 100.0 / batting["balls"], 0.0)
    batting["average"] = np.where(batting["dismissals"] > 0, batting["runs"] / batting["dismissals"], batting["runs"])
    batting["boundary_pct"] = np.where(batting["balls"] > 0, (batting["fours"] + batting["sixes"]) * 100.0 / batting["balls"], 0.0)
    batting["dot_pct"] = np.where(batting["balls"] > 0, batting["dots"] * 100.0 / batting["balls"], 0.0)

    # Filter to qualified batters (>= 60 balls)
    batting_qualified = batting[batting["balls"] >= 60].sort_values("runs", ascending=False)
    bat_path = DATA_CACHE / "batting_summary.tsv"
    batting_qualified.round(2).to_csv(bat_path, sep="\t", index=False)
    print(f"Saved {len(batting_qualified)} batters to {bat_path}")

    # -------------------------------------------------------------
    # 2. Bowling Summary
    # -------------------------------------------------------------
    print("Generating bowling summary...")
    bowling_wickets = ("bowled", "caught", "lbw", "stumped", "caught and bowled", "hit wicket")
    bowling = deliveries_df.groupby(["bowler", "bowler_id"]).agg(
        matches=("match_id", "nunique"),
        runs_conceded=("runs_total", lambda r: r.sum()),  # raw runs
        legal_balls=("extra_wides", lambda w: (w == 0).sum()),
        wickets=("wicket_kind", lambda k: k.isin(bowling_wickets).sum()),
        dots=("runs_total", lambda r: (r == 0).sum())
    ).reset_index()

    bowling["overs"] = bowling["legal_balls"] / 6.0
    bowling["economy"] = np.where(bowling["overs"] > 0, bowling["runs_conceded"] / bowling["overs"], 0.0)
    bowling["strike_rate"] = np.where(bowling["wickets"] > 0, bowling["legal_balls"] / bowling["wickets"], 0.0)
    bowling["average"] = np.where(bowling["wickets"] > 0, bowling["runs_conceded"] / bowling["wickets"], 0.0)
    bowling["dot_ball_pct"] = np.where(bowling["legal_balls"] > 0, bowling["dots"] * 100.0 / bowling["legal_balls"], 0.0)

    bowling_qualified = bowling[bowling["legal_balls"] >= 60].sort_values("wickets", ascending=False)
    bowl_path = DATA_CACHE / "bowling_summary.tsv"
    bowling_qualified.round(2).to_csv(bowl_path, sep="\t", index=False)
    print(f"Saved {len(bowling_qualified)} bowlers to {bowl_path}")

    # -------------------------------------------------------------
    # 3. Venue and Toss Summary
    # -------------------------------------------------------------
    print("Generating venue and toss summary...")
    # Innings 1 scores
    inn1 = deliveries_df[deliveries_df["innings_num"] == 1].groupby("match_id")["runs_total"].sum().reset_index()
    inn1.rename(columns={"runs_total": "inn1_score"}, inplace=True)
    m_with_score = matches_df.merge(inn1, on="match_id", how="left")

    # Match winner vs toss winner
    m_with_score["toss_match_win"] = (m_with_score["toss_winner"] == m_with_score["winner"]).astype(float)
    # Chase outcome: if winner == team batting second
    # Determine team batting second from deliveries
    batting_inn2 = deliveries_df[deliveries_df["innings_num"] == 2].groupby("match_id")["batting_team"].first().reset_index()
    batting_inn2.rename(columns={"batting_team": "chasing_team"}, inplace=True)
    m_with_chase = m_with_score.merge(batting_inn2, on="match_id", how="left")
    m_with_chase["chase_win"] = (m_with_chase["winner"] == m_with_chase["chasing_team"]).astype(float)
    m_with_chase["toss_field_first"] = (m_with_chase["toss_decision"] == "field").astype(float)

    venue_stats = m_with_chase.groupby("venue").agg(
        matches=("match_id", "count"),
        avg_inn1_score=("inn1_score", "mean"),
        chase_win_pct=("chase_win", lambda c: c.mean() * 100.0),
        toss_win_match_win_pct=("toss_match_win", lambda t: t.mean() * 100.0),
        toss_field_pct=("toss_field_first", lambda f: f.mean() * 100.0)
    ).reset_index()

    venue_qualified = venue_stats[venue_stats["matches"] >= 5].sort_values("matches", ascending=False)
    ven_path = DATA_CACHE / "venue_toss_summary.tsv"
    venue_qualified.round(2).to_csv(ven_path, sep="\t", index=False)
    print(f"Saved {len(venue_qualified)} venues to {ven_path}")

    # -------------------------------------------------------------
    # 4. Phase Comparison Summary
    # -------------------------------------------------------------
    print("Generating phase comparison summary...")
    phase_stats = deliveries_df.groupby(["match_type", "phase"]).agg(
        total_balls=("delivery_idx", "count"),
        runs=("runs_total", "sum"),
        wickets=("wicket_kind", lambda k: k.isin(bowling_wickets).sum()),
        dots=("runs_total", lambda r: (r == 0).sum()),
        fours=("runs_batter", lambda r: (r == 4).sum()),
        sixes=("runs_batter", lambda r: (r == 6).sum())
    ).reset_index()

    phase_stats["overs"] = phase_stats["total_balls"] / 6.0
    phase_stats["run_rate"] = phase_stats["runs"] / phase_stats["overs"]
    phase_stats["dot_pct"] = phase_stats["dots"] * 100.0 / phase_stats["total_balls"]
    phase_stats["boundary_pct"] = (phase_stats["fours"] + phase_stats["sixes"]) * 100.0 / phase_stats["total_balls"]
    phase_stats["balls_per_wicket"] = np.where(phase_stats["wickets"] > 0, phase_stats["total_balls"] / phase_stats["wickets"], 0.0)

    phase_path = DATA_CACHE / "phase_comparison.tsv"
    phase_stats.round(2).to_csv(phase_path, sep="\t", index=False)
    print(f"Saved phase comparison to {phase_path}")
    print("All analytical summaries successfully generated!")


if __name__ == "__main__":
    main()
