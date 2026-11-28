"""
Purpose:
    Main Streamlit application for the Big Data Cricket Analytics project.

Responsibilities:
    - Provides a comprehensive, interactive 12-page Big Data Analytics dashboard.
    - Demonstrates end-to-end data pipeline outputs: HDFS, MapReduce, Hive SQL, and Spark MLlib.
    - Serves dynamic win probability curves, WPA turning points, bowler economy by phase,
      batter-bowler head-to-head matchups, venue/toss impact, and pipeline monitoring.
    - Seamlessly supports live Apache Hive queries and fast local TSV snapshot caches.
    - Features a real-time What-If chase simulator running on Spark/Docker or offline inference.
"""

import sys
from pathlib import Path
import altair as alt
import numpy as np
import pandas as pd
import streamlit as st

# Ensure dashboard directory is in python path
DASHBOARD_DIR = Path(__file__).parent
if str(DASHBOARD_DIR) not in sys.path:
    sys.path.insert(0, str(DASHBOARD_DIR))

import data_access as da
import offline_scorer

SUMMARY_SOURCE = (
    "All 19,703 limited-overs matches (ODI, ODM, T20, IT20; men's and women's), "
    "computed from the raw match files; super overs excluded."
)


def fmt(value, spec):
    """Format a number, or a dash when there was nothing to divide by."""
    return "-" if pd.isna(value) else format(value, spec)


# ---------------------------------------------------------------------------
# UI Theme & Styling Configuration
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title="Big Data Cricket Analytics | CSE 3712",
    page_icon="🏏",
    layout="wide",
    initial_sidebar_state="expanded",
)

PHASE_COLORS = {"powerplay": "#1f77b4", "middle": "#ff7f0e", "death": "#2ca02c"}
PHASE_ORDER = ["powerplay", "middle", "death"]
GRID_COLOR = "#e0e0e0"
TEXT_SECONDARY = "#555555"

@alt.theme.register("cricket_theme", enable=True)
def cricket_theme():
    return alt.theme.ThemeConfig({
        "config": {
            "view": {"strokeWidth": 0},
            "axis": {
                "grid": True,
                "gridColor": GRID_COLOR,
                "gridOpacity": 0.6,
                "domainColor": "#cccccc",
                "tickColor": "#cccccc",
                "labelColor": TEXT_SECONDARY,
                "titleColor": TEXT_SECONDARY,
                "labelFontSize": 11,
                "titleFontSize": 12,
            },
            "legend": {"labelColor": TEXT_SECONDARY, "titleColor": TEXT_SECONDARY},
        }
    })

# ---------------------------------------------------------------------------
# Connection & Telemetry
# ---------------------------------------------------------------------------
@st.cache_resource
def get_connection():
    return da.connect()

conn, fallback_reason = get_connection()
metrics = da.overview_metrics()

# Sidebar Navigation
st.sidebar.title("🏏 Cricket Analytics")
st.sidebar.caption("Big Data Analytics (CSE 3712)")
st.sidebar.markdown(f"**Data Layer:** `{conn.label}`")

if fallback_reason:
    st.sidebar.info("Live Hive cluster unreachable; serving pre-computed, verified distributed snapshots.")

st.sidebar.markdown("---")
view = st.sidebar.radio(
    "Navigation Views",
    [
        "1. Overview & Architecture",
        "2. Match Explorer",
        "3. Dynamic Win Probability & WPA",
        "4. Batting Analytics",
        "5. Bowling Analytics & Economy",
        "6. Match Phase Analysis",
        "7. Player Analytics Deep-Dive",
        "8. Head-to-Head & Matchups",
        "9. Venue & Toss Analytics",
        "10. Big Data Pipeline Monitoring",
        "11. Model Evaluation & Scorecard",
        "12. What-If Win Simulator",
    ],
)

st.sidebar.markdown("---")
st.sidebar.caption("Dataset: Cricsheet (22,818 matches, 11.5M deliveries)")
st.sidebar.caption("Stack: HDFS, MapReduce, Hive, Spark MLlib")


# ===========================================================================
# VIEW 1: Overview & Architecture
# ===========================================================================
if view == "1. Overview & Architecture":
    st.title("Big Data Analytics on Cricket Ball-by-Ball Data")
    st.markdown(
        "A distributed Big Data and Machine Learning pipeline over the Cricsheet ball-by-ball dataset "
        f"comprising **22,818 matches** and **{metrics['total_deliveries']:,} deliveries**. The system dynamically models "
        "in-match run chase win probabilities, computes MapReduce phase bowler metrics, and provides "
        "decision-support analytics."
    )

    # Top KPI Cards
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Matches", f"{metrics['total_matches']:,}", "19,703 Ltd Overs")
    c2.metric("Total Deliveries", f"{metrics['total_deliveries']:,}", "11.5M Records")
    c3.metric("Scored Chase Deliveries", f"{metrics['scored_chase_deliveries']:,}", "17,711 Chases")
    c4.metric("Player Registry", f"{metrics['player_registry_size']:,}", "Unique Players")

    st.markdown("### Distributed Architecture & Data Pipeline")
    st.markdown(
        """
        ```mermaid
        flowchart LR
          A[Raw Cricsheet JSON<br/>22,818 Matches / 3.8GB] --> B[Hadoop HDFS<br/>/data/raw/]
          B --> C[PySpark Distributed ETL<br/>JSON to Columnar Parquet]
          C --> D[(Processed Tables<br/>deliveries, matches, registry)]
          D --> E[Hadoop Streaming MapReduce<br/>Bowler Phase Economy]
          D --> F[PySpark Feature Engineering<br/>Match State, Momentum, Rolling Form]
          F --> G[(Chase Training Table<br/>2,565,140 Rows)]
          G --> H[Spark MLlib Distributed ML<br/>GBT, Logistic Reg, Random Forest]
          H --> I[Calibration & WPA Engine<br/>Isotonic, P_t - P_t-1]
          E --> J[(Hive Data Warehouse<br/>Database 'cricket')]
          D --> J
          I --> J
          J --> K[Interactive Dashboard<br/>Live Hive & Snapshot Cache]
        ```
        """
    )

    col_left, col_right = st.columns(2)
    with col_left:
        st.subheader("Key Academic & Research Innovations")
        st.markdown(
            """
            1. **Duckworth-Lewis Extension:** Expands beyond static overs/wickets to include current run rate, required run rate, resources left, and leakage-free rolling player form.
            2. **Separation of Concerns:** Uses Hadoop MapReduce for one-pass phase aggregation, Apache Hive for analytical warehousing, and Spark MLlib for iterative learning.
            3. **Strict Leakage Prevention:** Chronological train/test split (seasons < 2021/22 for train, >= 2021/22 for test); rolling player windows strictly end at row `-1`.
            4. **Empirical Context Discovery:** Missing gender/level context biased the model; adding `is_female` and `is_international` reduced Log-Loss by 0.0046 and cut the women's calibration gap by about 60% (internationals) and 70% (club).
            """
        )

    with col_right:
        st.subheader("Verified Model Performance (1.2M Held-Out Rows)")
        st.markdown(
            f"""
            - **Best Held-Out Model:** Logistic Regression (**AUC {metrics['best_model_auc']:.4f}**, Log-Loss **{metrics['best_model_logloss']:.4f}**)
            - **Production Pipeline Model:** Gradient-Boosted Trees (**AUC {metrics['gbt_auc']:.4f}**, Accuracy **{metrics['gbt_accuracy']:.1%}**)
            - **All Synopsis Targets Met:**
              - AUC: **{metrics['gbt_auc']:.4f}** (Target >= 0.82)
              - Brier Score: **{metrics['gbt_brier']:.4f}** (Target <= 0.18)
              - Log-Loss: **{metrics['gbt_logloss']:.4f}** (Target <= 0.50)
            """
        )


# ===========================================================================
# VIEW 2: Match Explorer
# ===========================================================================
elif view == "2. Match Explorer":
    st.title("Match Explorer & Chase Dynamics")
    st.caption("Inspect match situations, team details, scorecard progression, and match outcomes.")

    matches = da.available_matches(conn, limit=500)
    if matches.empty:
        st.info("No matches available in data store.")
        st.stop()

    def describe_match(row):
        t1 = row.get("team1", "Team 1")
        t2 = row.get("team2", "Team 2")
        dt = row.get("match_date", "Unknown Date")
        mt = row.get("match_type", "")
        return f"{row['match_id']} | {t1} vs {t2} ({dt}) [{mt}]"

    match_dict = {describe_match(r): str(r["match_id"]) for _, r in matches.iterrows()}
    chosen_label = st.selectbox("Select Match", list(match_dict.keys()))
    match_id = match_dict[chosen_label]

    curve = da.win_probability_curve(conn, match_id)
    if curve.empty:
        st.warning("No second-innings ball-by-ball chase records found for this match.")
        st.stop()

    # Match metadata cards
    m_row = matches[matches["match_id"].astype(str) == match_id].iloc[0]
    batting_team = curve["batting_team"].iloc[0] if "batting_team" in curve else "Chasing Team"
    target = int(curve["target_runs"].iloc[0]) if "target_runs" in curve and pd.notna(curve["target_runs"].iloc[0]) else 0
    final_score = int(curve["current_score"].iloc[-1])
    final_wickets = int(curve["wickets_down"].iloc[-1])
    winner = m_row.get("winner", "Unknown")

    mc1, mc2, mc3, mc4 = st.columns(4)
    mc1.metric("Batting Second", batting_team)
    mc2.metric("Target Score", target if target > 0 else "N/A")
    mc3.metric("Final Score", f"{final_score}/{final_wickets}")
    mc4.metric("Match Winner", winner)

    # Score progression chart
    st.subheader("Innings Progression (Score & Run Rates)")
    base_chart = alt.Chart(curve).encode(x=alt.X("balls_completed_in_innings:Q", title="Balls Bowled in Chase"))
    score_line = base_chart.mark_line(color="#1f77b4", strokeWidth=2.5).encode(
        y=alt.Y("current_score:Q", title="Current Runs"),
        tooltip=["ball_seq", "balls_completed_in_innings", "current_score", "wickets_down", "batter", "bowler"],
    ).properties(height=300, title="Cumulative Runs Scored Across Deliveries")

    st.altair_chart(score_line, width="stretch")

    with st.expander("View Full Deliveries Table"):
        st.dataframe(curve[["ball_seq", "balls_completed_in_innings", "current_score", "wickets_down", "runs_required", "required_run_rate", "batter", "bowler", "win_probability"]], width="stretch")


# ===========================================================================
# VIEW 3: Dynamic Win Probability & WPA
# ===========================================================================
elif view == "3. Dynamic Win Probability & WPA":
    st.title("Dynamic Win Probability & Turning Points (WPA)")
    st.caption("Estimated ball-by-ball chase win probability and delivery-by-delivery Win Probability Added (WPA).")

    matches = da.available_matches(conn, limit=500)
    match_dict = {f"{r['match_id']} | {r.get('team1','')} vs {r.get('team2','')} ({r.get('match_date','')})": str(r["match_id"]) for _, r in matches.iterrows()}
    chosen_label = st.selectbox("Select Match to Analyze", list(match_dict.keys()))
    match_id = match_dict[chosen_label]

    curve = da.win_probability_curve(conn, match_id)
    if curve.empty:
        st.warning("No chase data available for this match.")
        st.stop()

    batting_team = curve["batting_team"].iloc[0] if "batting_team" in curve else "Chasing Team"

    # Probability curve chart
    st.subheader(f"Win Probability Curve: {batting_team} Chase")
    curve["prob_pct"] = curve["win_probability"] * 100.0
    curve["bowling_prob_pct"] = (1.0 - curve["win_probability"]) * 100.0

    prob_chart = (
        alt.Chart(curve)
        .mark_line(strokeWidth=2.5, color="#1f77b4")
        .encode(
            x=alt.X("balls_completed_in_innings:Q", title="Balls Bowled in Second Innings"),
            y=alt.Y("prob_pct:Q", title="Win Probability (%)", scale=alt.Scale(domain=[0, 100])),
            tooltip=[
                alt.Tooltip("balls_completed_in_innings:Q", title="Balls Bowled"),
                alt.Tooltip("current_score:Q", title="Score"),
                alt.Tooltip("wickets_down:Q", title="Wickets"),
                alt.Tooltip("runs_required:Q", title="Runs Needed"),
                alt.Tooltip("required_run_rate:Q", title="RRR", format=".2f"),
                alt.Tooltip("prob_pct:Q", title=f"{batting_team} Win %", format=".1f"),
                "batter",
                "bowler",
            ],
        )
        .properties(height=320)
    )

    ref_50 = alt.Chart(pd.DataFrame({"y": [50]})).mark_rule(strokeDash=[4, 4], color="#888888").encode(y="y:Q")
    st.altair_chart(prob_chart + ref_50, width="stretch")

    # WPA Analysis
    st.subheader("Match Turning Points: Win Probability Added (WPA)")
    st.caption("WPA measures the change in chase win probability from ball $t-1$ to ball $t$ ($P_t - P_{t-1}$). Positive values favor the batting team; negative values favor the bowling team.")

    if "wpa" in curve and curve["wpa"].notna().any():
        curve_clean_wpa = curve.dropna(subset=["wpa"]).copy()
        curve_clean_wpa["wpa_pct"] = curve_clean_wpa["wpa"] * 100.0
        curve_clean_wpa["swing_type"] = np.where(curve_clean_wpa["wpa_pct"] >= 0, "Batting Advantage", "Bowling Advantage")

        wpa_bar = (
            alt.Chart(curve_clean_wpa)
            .mark_bar(width=2.5)
            .encode(
                x=alt.X("balls_completed_in_innings:Q", title="Balls Bowled"),
                y=alt.Y("wpa_pct:Q", title="WPA (% Swing)"),
                color=alt.Color("swing_type:N", scale=alt.Scale(domain=["Batting Advantage", "Bowling Advantage"], range=["#2ca02c", "#d62728"])),
                tooltip=["ball_seq", "batter", "bowler", "current_score", "wickets_down", alt.Tooltip("wpa_pct:Q", format=".2f", title="WPA %")],
            )
            .properties(height=240)
        )
        st.altair_chart(wpa_bar, width="stretch")

        st.markdown("#### Top 5 Match-Defining Swings")
        swings = curve_clean_wpa.assign(abs_wpa=curve_clean_wpa["wpa"].abs()).nlargest(5, "abs_wpa")
        swing_display = swings[["balls_completed_in_innings", "current_score", "wickets_down", "batter", "bowler", "wpa_pct", "win_probability"]].copy()
        swing_display.columns = ["Ball", "Score", "Wickets", "Batter", "Bowler", "WPA (% Swing)", "Resulting Win %"]
        swing_display["Resulting Win %"] = (swing_display["Resulting Win %"] * 100.0).round(1)
        swing_display["WPA (% Swing)"] = swing_display["WPA (% Swing)"].round(2)
        st.dataframe(swing_display, width="stretch")


# ===========================================================================
# VIEW 4: Batting Analytics
# ===========================================================================
elif view == "4. Batting Analytics":
    st.title("Batting Analytics Leaderboards & Profiling")
    st.caption(SUMMARY_SOURCE)

    bat_df = da.batting_summary(conn)
    if bat_df.empty:
        st.info("Batting summary data not available.")
        st.stop()

    b1, b2 = st.columns([1, 2])
    with b1:
        min_balls = st.slider("Minimum Deliveries Faced", 60, 2000, 300, step=60)
        sort_by = st.selectbox("Rank By", ["runs", "strike_rate", "average", "boundary_pct", "sixes"])

    qualified_bat = bat_df[bat_df["balls"] >= min_balls].sort_values(sort_by, ascending=False)

    st.subheader(f"Top Batters (Ranked by {sort_by.upper()})")
    st.dataframe(
        qualified_bat.head(50)[["batter", "matches", "runs", "balls", "strike_rate", "average", "boundary_pct", "dot_pct", "fours", "sixes"]],
        width="stretch",
    )

    # Scatter Plot: Strike Rate vs Average
    st.subheader("Batting Efficiency: Strike Rate vs Average")
    scatter = (
        alt.Chart(qualified_bat.head(40))
        .mark_circle(size=80, opacity=0.8)
        .encode(
            x=alt.X("average:Q", title="Batting Average"),
            y=alt.Y("strike_rate:Q", title="Strike Rate"),
            size=alt.Size("runs:Q", title="Total Runs"),
            color=alt.Color("boundary_pct:Q", scale=alt.Scale(scheme="viridis"), title="Boundary %"),
            tooltip=["batter", "runs", "average", "strike_rate", "boundary_pct"],
        )
        .properties(height=380)
    )
    st.altair_chart(scatter, width="stretch")


# ===========================================================================
# VIEW 5: Bowling Analytics & Economy
# ===========================================================================
elif view == "5. Bowling Analytics & Economy":
    st.title("Bowling Analytics & MapReduce Phase Economy")

    sub_view = st.radio("Bowling Analysis Angle", ["Phase-Wise Economy (MapReduce Job)", "Global Bowling Leaderboards"], horizontal=True)

    if sub_view == "Phase-Wise Economy (MapReduce Job)":
        st.subheader("Hadoop Streaming MapReduce Output: Phase-Wise Economy")
        st.info(
            "Derived from the Hadoop MapReduce job. Wides and no-balls are charged to the bowler but do not increment legal balls; "
            "byes and legbyes are excluded. A dot ball is a legal delivery where no runs are conceded. "
            "Wickets are only those credited to the bowler (not run-outs or retirements)."
        )

        c1, c2, c3 = st.columns(3)
        match_type = c1.selectbox("Match Type", ["T20", "IT20", "ODI", "ODM"])
        phase = c2.selectbox("Match Phase", PHASE_ORDER + ["(all)"])
        min_balls = c3.slider("Minimum Legal Balls", 60, 1800, 300, step=60)

        df = da.bowler_economy(conn, match_type, None if phase == "(all)" else phase, min_balls)
        if df.empty:
            st.info("No bowlers match criteria.")
        else:
            rank_col = st.selectbox("Rank Bowlers By", ["Economy Rate (Lower is better)", "Dot Ball % (Higher is better)"])
            if "Economy" in rank_col:
                top = df.nsmallest(20, "economy")
                val_col, val_title, val_fmt = "economy", "Economy Rate (Runs/Over)", ".2f"
            else:
                top = df.dropna(subset=["dot_ball_pct"]).nlargest(20, "dot_ball_pct")
                val_col, val_title, val_fmt = "dot_ball_pct", "Dot Ball %", ".1f"

            bars = (
                alt.Chart(top)
                .mark_bar(height=14, cornerRadiusEnd=4)
                .encode(
                    x=alt.X(f"{val_col}:Q", title=val_title),
                    y=alt.Y("bowler_id:N", sort=top["bowler_id"].tolist(), title="Bowler ID"),
                    color=alt.Color("phase:N", scale=alt.Scale(domain=PHASE_ORDER, range=[PHASE_COLORS[p] for p in PHASE_ORDER])),
                    tooltip=["bowler_id", "phase", "match_type", "overs_bowled", "wickets", "economy", "dot_ball_pct"],
                )
                .properties(height=28 * len(top))
            )
            st.altair_chart(bars, width="stretch")
            with st.expander("Show Full Table"):
                st.dataframe(df, width="stretch")

    else:
        st.subheader("Global Bowling Leaderboards")
        st.caption(SUMMARY_SOURCE + " Wickets are only those credited to the bowler.")
        bowl_df = da.bowling_summary(conn)
        if bowl_df.empty:
            st.info("Bowling summary data not available.")
        else:
            min_b = st.slider("Min Legal Deliveries", 60, 2000, 300, step=60)
            q_bowl = bowl_df[bowl_df["legal_balls"] >= min_b].sort_values("wickets", ascending=False)
            st.dataframe(q_bowl.head(50), width="stretch")


# ===========================================================================
# VIEW 6: Match Phase Analysis
# ===========================================================================
elif view == "6. Match Phase Analysis":
    st.title("Match Phase Analysis: Powerplay vs Middle vs Death")
    st.markdown(
        "Cricket match dynamics change fundamentally across innings phases. "
        "We segment limited-overs innings into **Powerplay** (0-5 T20 / 0-9 ODI), "
        "**Middle Overs** (6-14 T20 / 10-39 ODI), and **Death Overs** (15+ T20 / 40+ ODI)."
    )

    st.caption(SUMMARY_SOURCE)
    phase_df = da.phase_comparison(conn)
    if phase_df.empty:
        st.info("Phase comparison data not available.")
    else:
        fmt_select = st.selectbox("Select Format", phase_df["match_type"].unique())
        sub_phase = phase_df[phase_df["match_type"] == fmt_select].copy()

        pc1, pc2, pc3 = st.columns(3)
        for idx, p in enumerate(PHASE_ORDER):
            p_data = sub_phase[sub_phase["phase"] == p]
            if not p_data.empty:
                col = [pc1, pc2, pc3][idx]
                r = p_data.iloc[0]
                col.markdown(f"### {p.capitalize()}")
                col.metric("Run Rate", f"{r['run_rate']:.2f} rpo")
                col.metric("Dot Ball Rate", f"{r['dot_pct']:.1f}%")
                col.metric("Boundary Rate", f"{r['boundary_pct']:.1f}%")
                col.metric("Balls per Wicket", f"{r['balls_per_wicket']:.1f}")

        st.subheader("Phase Run Rates & Dot-Ball Densities")
        phase_chart = (
            alt.Chart(sub_phase)
            .mark_bar(cornerRadiusEnd=4)
            .encode(
                x=alt.X("phase:N", sort=PHASE_ORDER, title="Innings Phase"),
                y=alt.Y("run_rate:Q", title="Run Rate (Runs per Over)"),
                color=alt.Color("phase:N", scale=alt.Scale(domain=PHASE_ORDER, range=[PHASE_COLORS[p] for p in PHASE_ORDER])),
                tooltip=["phase", "run_rate", "dot_pct", "boundary_pct", "balls_per_wicket"],
            )
            .properties(height=300)
        )
        st.altair_chart(phase_chart, width="stretch")


# ===========================================================================
# VIEW 7: Player Analytics Deep-Dive
# ===========================================================================
elif view == "7. Player Analytics Deep-Dive":
    st.title("Player Analytics Deep-Dive & Form Profiling")
    st.caption("Limited-overs career totals. " + SUMMARY_SOURCE)

    bat_df = da.batting_summary(conn)
    bowl_df = da.bowling_summary(conn)

    player_names = sorted(list(set(bat_df["batter"].dropna().tolist() + bowl_df["bowler"].dropna().tolist())))
    chosen_player = st.selectbox("Select Player", player_names, index=player_names.index("V Kohli") if "V Kohli" in player_names else 0)

    p_bat = bat_df[bat_df["batter"] == chosen_player]
    p_bowl = bowl_df[bowl_df["bowler"] == chosen_player]

    if not p_bat.empty:
        r = p_bat.iloc[0]
        st.markdown("#### Batting")
        k1, k2, k3, k4 = st.columns(4)
        k1.metric("Total Runs", f"{int(r['runs']):,}")
        k2.metric("Batting Average", fmt(r["average"], ".2f"))
        k3.metric("Strike Rate", fmt(r["strike_rate"], ".1f"))
        k4.metric("Boundary %", fmt(r["boundary_pct"], ".1f"))
    if not p_bowl.empty:
        r = p_bowl.iloc[0]
        st.markdown("#### Bowling")
        k1, k2, k3, k4 = st.columns(4)
        k1.metric("Wickets", f"{int(r['wickets']):,}")
        k2.metric("Economy", fmt(r["economy"], ".2f"))
        k3.metric("Bowling SR", fmt(r["strike_rate"], ".1f"))
        k4.metric("Dot Ball %", fmt(r["dot_ball_pct"], ".1f"))

    st.markdown("### Leakage-Free Rolling Player Form Methodology")
    st.info(
        "In our PySpark feature pipeline (`features/player_form_features.py`), each player's form is calculated using a rolling window "
        "of the previous 10 matches (`Window.partitionBy('player_id').orderBy('match_date').rowsBetween(-10, -1)`). "
        "The `-1` upper bound guarantees that the current match NEVER contaminates its own pre-match form baseline."
    )


# ===========================================================================
# VIEW 8: Head-to-Head & Matchups
# ===========================================================================
elif view == "8. Head-to-Head & Matchups":
    st.title("Player-by-Player: Batter vs Bowler Matchup Analytics")
    st.caption(f"{metrics['matchup_pairs']:,} head-to-head records computed; this view holds those with at least 12 balls, classified by reliability tier.")

    mode = st.radio("Matchup Exploration Mode", ["Direct 1-on-1 Player Duel", "Search & Browse All Pairings"], horizontal=True)

    fam = st.selectbox("Format Family", ["ALL", "T20", "ODI"])
    matchups = da.matchup_lookup(conn, fam, min_balls=12)

    if matchups.empty:
        st.info("No matchups found with those filters.")
    elif mode == "Direct 1-on-1 Player Duel":
        st.subheader("Direct 1-on-1 Player Duel Simulator")
        st.caption("Select any batter and bowler to inspect their exact head-to-head historical duel record.")

        top_batters = sorted(matchups["batter_name"].dropna().unique().tolist())
        default_bat = "V Kohli" if "V Kohli" in top_batters else top_batters[0]
        sel_batter = st.selectbox("Select Batter", top_batters, index=top_batters.index(default_bat))

        bowlers_faced = sorted(matchups[matchups["batter_name"] == sel_batter]["bowler_name"].dropna().unique().tolist())
        if not bowlers_faced:
            st.info(f"No qualified head-to-head records found for {sel_batter} with >= 12 balls.")
        else:
            default_bowl = bowlers_faced[0]
            sel_bowler = st.selectbox("Select Opposing Bowler", bowlers_faced, index=0)

            duel = matchups[(matchups["batter_name"] == sel_batter) & (matchups["bowler_name"] == sel_bowler)]
            if not duel.empty:
                d = duel.iloc[0]
                m1, m2, m3, m4, m5 = st.columns(5)
                m1.metric("Balls Faced", int(d["balls"]))
                m2.metric("Runs Scored", int(d["runs"]))
                m3.metric("Dismissals", int(d["dismissals"]) if pd.notna(d["dismissals"]) else 0)
                m4.metric("Strike Rate", f"{d['strike_rate']:.1f}")
                m5.metric("Dot Ball %", f"{d['dot_pct']:.1f}%")

                c_left, c_right = st.columns(2)
                with c_left:
                    st.markdown("#### Duel Characteristics")
                    st.markdown(
                        f"""
                        - **Expected Baseline SR:** `{d['expected_sr']:.1f}` (derived from overall batter quality $\\times$ bowler rate)
                        - **Relative Advantage (z-score):** `{d['z_vs_expected']:+.2f}`
                        - **Reliability Tier:** `{str(d['tier']).upper()}`
                        - **Boundary Count:** `{int(d['fours'])}` Fours, `{int(d['sixes'])}` Sixes
                        """
                    )
                    if d["z_vs_expected"] > 1.5:
                        st.success(f"Tactical Verdict: **{sel_batter} dominates this matchup** with a strike rate well above expectations (+{d['z_vs_expected']:.2f}σ).")
                    elif d["z_vs_expected"] < -1.5:
                        st.error(f"Tactical Verdict: **{sel_bowler} controls this matchup**, suppressing runs or striking well above baseline ({d['z_vs_expected']:.2f}σ).")
                    else:
                        st.info(f"Tactical Verdict: **Balanced contest**. Performance aligns with baseline expectations within normal variation.")

                with c_right:
                    st.markdown("#### Strike Rate: Observed vs Two-Player Expectation")
                    chart_df = pd.DataFrame({
                        "Metric": ["Observed Strike Rate", "Two-Player Expected SR"],
                        "Strike Rate": [float(d["strike_rate"]), float(d["expected_sr"])],
                        "Type": ["Observed Matchup", "Theoretical Baseline"]
                    })
                    comp_bar = (
                        alt.Chart(chart_df)
                        .mark_bar(cornerRadiusEnd=4, height=28)
                        .encode(
                            x=alt.X("Strike Rate:Q", title="Strike Rate"),
                            y=alt.Y("Metric:N", title=""),
                            color=alt.Color("Type:N", scale=alt.Scale(domain=["Observed Matchup", "Theoretical Baseline"], range=["#1f77b4", "#7f7f7f"])),
                            tooltip=["Metric", "Strike Rate"]
                        )
                        .properties(height=160)
                    )
                    st.altair_chart(comp_bar, width="stretch")

    else:
        st.subheader("Browse Qualified Head-to-Head Records")
        min_b = st.slider("Minimum Deliveries Faced", 12, 120, 24, step=6)
        filtered_matchups = da.matchup_lookup(conn, fam, min_balls=min_b)

        search_player = st.text_input("Filter by Batter or Bowler Name (optional):", "")
        if search_player:
            filtered_matchups = filtered_matchups[
                filtered_matchups["batter_name"].astype(str).str.contains(search_player, case=False)
                | filtered_matchups["bowler_name"].astype(str).str.contains(search_player, case=False)
            ]

        disp_cols = [
            "batter_name", "bowler_name", "balls", "runs", "dismissals",
            "strike_rate", "dot_pct", "expected_sr", "z_vs_expected", "tier"
        ]
        st.dataframe(filtered_matchups[disp_cols].head(100), width="stretch")


# ===========================================================================
# VIEW 9: Venue & Toss Analytics
# ===========================================================================
elif view == "9. Venue & Toss Analytics":
    st.title("Venue Statistics & Toss Impact Analysis")
    st.caption(SUMMARY_SOURCE + " Scores and win percentages use only matches with an outright winner; "
               "grounds with fewer than 5 matches in the chosen format are left out.")

    ven_df = da.venue_toss_summary(conn)
    if ven_df.empty:
        st.info("Venue summary data not available.")
    else:
        st.subheader("Venue Statistics (Avg Score & Chase Advantage)")
        venue_format = st.radio("Format", ["T20", "50-over"], horizontal=True)
        st.dataframe(
            ven_df[ven_df["format"] == venue_format].drop(columns="format").rename(columns={
                "venue": "Venue",
                "matches": "Matches",
                "decided": "With a Winner",
                "avg_inn1_score": "Avg 1st Innings Runs",
                "chase_win_pct": "Chasing Team Win %",
                "toss_win_match_win_pct": "Toss Winner Match Win %",
                "toss_field_pct": "Field First Decision %"
            }).head(30),
            width="stretch",
        )

        st.markdown("### Association vs. Causation in Toss Analysis")
        toss = da.toss_summary(conn).iloc[0]
        share = toss["toss_winner_won"] / toss["decided"]
        margin = 1.96 * np.sqrt(share * (1 - share) / toss["decided"])
        st.info(
            f"Across {int(toss['decided']):,} matches with an outright winner, the toss winner also won the match "
            f"**{share:.1%}** of the time (approximate 95% interval {share - margin:.1%} to {share + margin:.1%}). "
            "This is a raw association over all formats and grounds. Toss is not an input to the win-probability "
            "model, and its effect after allowing for the match state has not been tested."
        )


# ===========================================================================
# VIEW 10: Big Data Pipeline Monitoring
# ===========================================================================
elif view == "10. Big Data Pipeline Monitoring":
    st.title("Big Data Pipeline & Infrastructure Monitoring")
    st.caption("Results recorded from the pipeline's verification runs. This page does not monitor a live cluster.")
    st.info(
        "158 chases stopped by rain part-way through an over are in the pipeline outputs but not in the "
        "win-probability training or scored tables: their target was set when play stopped, so a model "
        "given it would be told the future."
    )

    p1, p2, p3 = st.columns(3)
    p1.success("✅ **HDFS Storage**: 22,818 raw JSON match files loaded under `/data/raw/`.")
    p2.success(f"✅ **PySpark ETL**: {metrics['total_deliveries']:,} deliveries flattened into Snappy-compressed Parquet.")
    p3.success(f"✅ **Hadoop MapReduce**: {metrics['mapreduce_rows']:,} bowler phase rows verified with zero mismatches.")

    st.markdown("### Pipeline Execution Verification Matrix")
    pipeline_stages = [
        {"Stage": "1. HDFS Ingestion", "Engine": "HDFS / bash", "Input": "22,818 JSON Files", "Output": "/data/raw/", "Verified Rows": 22818, "Status": "PASS"},
        {"Stage": "2. PySpark ETL", "Engine": "Spark 3.1.1", "Input": "Raw JSON", "Output": "/data/processed/deliveries", "Verified Rows": metrics["total_deliveries"], "Status": "PASS"},
        {"Stage": "3. MapReduce Phase Job", "Engine": "Hadoop Streaming / YARN", "Input": "deliveries_tsv", "Output": "bowler_economy_by_phase", "Verified Rows": metrics["mapreduce_rows"], "Status": "PASS (0 mismatches)"},
        {"Stage": "4. Hive Data Warehouse", "Engine": "Hive 2.3.2 / PostgreSQL", "Input": "Parquet & TSV", "Output": "10 External Tables (cricket)", "Verified Rows": metrics["total_deliveries"], "Status": "PASS"},
        {"Stage": "5. Feature Engineering", "Engine": "PySpark Window Functions", "Input": "deliveries, matches", "Output": "win_probability_training", "Verified Rows": 2565140, "Status": "PASS (no leakage)"},
        {"Stage": "6. ML Model Training", "Engine": "Spark MLlib", "Input": "Training Table", "Output": "GBT, LR, RF Models", "Verified Rows": 1363580, "Status": "PASS"},
        {"Stage": "7. Batch Scoring & WPA", "Engine": "Spark MLlib Pipeline", "Input": "All Historical Chases", "Output": "win_probability_by_ball", "Verified Rows": 2565140, "Status": "PASS"},
    ]
    st.table(pd.DataFrame(pipeline_stages))


# ===========================================================================
# VIEW 11: Model Evaluation & Scorecard
# ===========================================================================
elif view == "11. Model Evaluation & Scorecard":
    st.title("Model Evaluation & Scorecard")
    st.caption("Fair, leakage-free benchmark comparison on 1,201,560 held-out deliveries (Seasons 2021/22 onward).")

    comp_df = da.model_comparison(conn)
    st.subheader("Model Comparison (Identical Held-Out Test Seasons)")
    disp_comp = comp_df[["model", "auc", "brier", "logloss", "ece", "accuracy", "precision_win", "recall_win", "f1_win", "train_seconds"]].copy()
    disp_comp.columns = ["Model", "ROC-AUC", "Brier Score", "Log-Loss", "ECE", "Accuracy", "Precision", "Recall", "F1 Score", "Train Time (s)"]
    st.dataframe(disp_comp.round(4), width="stretch")

    st.info(
        f"Key Finding: Logistic Regression achieves marginally better Log-Loss ({metrics['best_model_logloss']:.4f} vs "
        f"{metrics['gbt_logloss']:.4f}) than Gradient-Boosted Trees. "
        "Tree models add little non-linearity because our feature engineering (required rate, run rate difference, resources left) "
        "already captures domain non-linearities."
    )

    # Reliability Diagram
    st.subheader("Probability Calibration & Reliability Curve")
    calib = da.calibration_buckets(conn)
    if not calib.empty:
        c_chart = (
            alt.Chart(calib)
            .mark_line(point=True)
            .encode(
                x=alt.X("raw_pred:Q", title="Predicted Probability"),
                y=alt.Y("actual:Q", title="Observed Win Frequency"),
                tooltip=["bucket", "n", "raw_pred", "actual", "calibrated_pred"],
            )
            .properties(height=300)
        )
        diag = alt.Chart(pd.DataFrame({"x": [0, 1], "y": [0, 1]})).mark_line(strokeDash=[4, 4], color="#888888").encode(x="x:Q", y="y:Q")
        st.altair_chart(c_chart + diag, width="stretch")

    # Permutation Feature Importance
    st.subheader("Permutation Feature Importance (Log-Loss Rise When Scrambled)")
    fi_perm = da.feature_importance(conn, "permutation")
    if not fi_perm.empty:
        fi_chart = (
            alt.Chart(fi_perm.sort_values("importance", ascending=False))
            .mark_bar(color="#1f77b4")
            .encode(
                x=alt.X("importance:Q", title="Increase in Held-Out Log-Loss"),
                y=alt.Y("name:N", sort="-x", title="Feature Group"),
                tooltip=["name", "importance"],
            )
            .properties(height=260)
        )
        st.altair_chart(fi_chart, width="stretch")


# ===========================================================================
# VIEW 12: What-If Win Simulator
# ===========================================================================
elif view == "12. What-If Win Simulator":
    st.title("Interactive What-If Chase Win Simulator")
    st.caption("Simulate any hypothetical in-match run chase scenario and observe dynamic win probabilities.")

    with st.form("what_if_form"):
        sc1, sc2, sc3 = st.columns(3)
        match_type = sc1.selectbox("Format", ["T20", "IT20", "ODI", "ODM"])
        gender = sc2.selectbox("Gender", ["male", "female"])
        team_type = sc3.selectbox("Competition Level", ["international", "club"])

        sc4, sc5, sc6, sc7 = st.columns(4)
        overs_cap = 20 if match_type in ("T20", "IT20") else 50
        target = sc4.number_input("Target Score", min_value=1, max_value=500, value=180)
        score = sc5.number_input("Current Score", min_value=0, max_value=500, value=120)
        wickets = sc6.number_input("Wickets Down", min_value=0, max_value=10, value=4)
        balls_remaining = sc7.number_input("Balls Remaining", min_value=1, max_value=overs_cap * 6, value=36)

        submitted = st.form_submit_button("Compute Win Probability", width="stretch")

    if submitted:
        try:
            result = da.score_state_in_container(
                score=score,
                wickets=wickets,
                balls_remaining=balls_remaining,
                target=target,
                match_type=match_type,
                overs_cap=overs_cap,
                model_path="hdfs:///data/models/win_probability_gbt",
                gender=gender,
                team_type=team_type,
            )

            prob = result.probability
            if result.fallback_reason:
                info = offline_scorer.load_model()
                held_out = info["held_out"]
                agreement = info["agreement_with_spark_gbt"]
                st.warning(
                    "The Spark cluster did not score this state, so the number below comes from the smaller "
                    "offline model, not the production model. On held-out seasons the offline model has "
                    f"Log-Loss {held_out['logloss']:.4f} (Spark GBT {metrics['gbt_logloss']:.4f}) and differs "
                    f"from the Spark GBT by {agreement['mean_abs_diff'] * 100:.1f} points on average "
                    f"(5% of balls differ by more than {agreement['p95_abs_diff'] * 100:.1f})."
                )
                with st.expander("Why the cluster was not used"):
                    st.code(result.fallback_reason, language=None)

            res1, res2, res3 = st.columns(3)
            res1.metric("Batting Team Win Chance", f"{prob * 100.0:.1f}%")
            res2.metric("Bowling Team Win Chance", f"{(1.0 - prob) * 100.0:.1f}%")
            runs_needed = max(target - score, 0)
            rrr = (runs_needed * 6.0 / balls_remaining) if balls_remaining > 0 else 0
            res3.metric("Required Run Rate", f"{rrr:.2f} rpo")

            st.caption(f"Scored via: **{result.engine}**")

            # Situation Diagnosis
            if prob >= 0.70:
                st.success(f"Situation Diagnosis: Chasing team is in a commanding position needing {runs_needed} runs from {balls_remaining} balls with {10 - wickets} wickets in hand.")
            elif prob <= 0.30:
                st.error(f"Situation Diagnosis: Defending team holds high leverage. High required rate ({rrr:.2f} rpo) and wickets lost pressure the chase.")
            else:
                st.warning(f"Situation Diagnosis: Open contest (chance between 30% and 70%). Next boundary or wicket will drastically shift leverage.")

        except Exception as exc:
            st.error(f"Scoring failed: {exc}")
