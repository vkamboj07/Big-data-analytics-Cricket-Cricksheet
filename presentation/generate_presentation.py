"""
Purpose:
    Generates a professional 15-slide PowerPoint presentation (.pptx)
    for the CSE 3712 Big Data Analytics End-Term Evaluation.

Covers:
    - Slide 1: Title, Project Domain, and Team Information
    - Slide 2: Problem Definition & Sports Analytics Motivation
    - Slide 3: Literature Survey & 10 Critical Research Gaps
    - Slide 4: Project Objectives & Handout Requirement Mapping
    - Slide 5: Big Data Dataset Scale (Cricsheet 11.5M Deliveries)
    - Slide 6: End-to-End Distributed Architecture (HDFS, MapReduce, Hive, Spark)
    - Slide 7: PySpark Distributed ETL & Schema Normalization
    - Slide 8: Hadoop MapReduce Phase Analytics (Bowler Economy by Phase)
    - Slide 9: Hive Data Warehousing & Analytical SQL Queries
    - Slide 10: Spark MLlib Feature Engineering & Leakage Prevention
    - Slide 11: Machine Learning Model Comparison (GBT vs LR vs RF)
    - Slide 12: Model Calibration (Isotonic) & Win Probability Added (WPA)
    - Slide 13: Feature Importance & Missing Context Discovery
    - Slide 14: Interactive Dashboard & Demonstration Walkthrough
    - Slide 15: Limitations, Conclusion, and Viva Readiness
"""

import os
from pathlib import Path
from pptx import Presentation
from pptx.util import Inches, Pt
from pptx.dml.color import RGBColor
from pptx.enum.text import PP_ALIGN
from pptx.enum.shapes import MSO_SHAPE

OUTPUT_DIR = Path(__file__).parent
OUTPUT_FILE = OUTPUT_DIR / "Big_Data_Cricket_Analytics_Final_Presentation.pptx"

# Color Palette: Navy, Blue, White, Light Grey
COLOR_NAVY = RGBColor(15, 23, 42)      # #0f172a
COLOR_BLUE = RGBColor(30, 58, 138)     # #1e3a8a
COLOR_ACCENT = RGBColor(37, 99, 235)   # #2563eb
COLOR_WHITE = RGBColor(255, 255, 255)
COLOR_TEXT_DARK = RGBColor(30, 41, 59)
COLOR_TEXT_MUTED = RGBColor(100, 116, 139)
COLOR_BG_CARD = RGBColor(241, 245, 249)


def create_deck():
    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)
    blank_layout = prs.slide_layouts[6]

    def add_header(slide, title_text, category="CSE 3712: BIG DATA ANALYTICS PROJECT EVALUATION"):
        # Category Banner
        cat_box = slide.shapes.add_textbox(Inches(0.8), Inches(0.4), Inches(11.7), Inches(0.4))
        tf_cat = cat_box.text_frame
        p_cat = tf_cat.paragraphs[0]
        p_cat.text = category.upper()
        p_cat.font.size = Pt(11)
        p_cat.font.bold = True
        p_cat.font.color.rgb = COLOR_ACCENT

        # Slide Title
        title_box = slide.shapes.add_textbox(Inches(0.8), Inches(0.7), Inches(11.7), Inches(0.8))
        tf_t = title_box.text_frame
        p_t = tf_t.paragraphs[0]
        p_t.text = title_text
        p_t.font.size = Pt(24)
        p_t.font.bold = True
        p_t.font.color.rgb = COLOR_NAVY

    # -----------------------------------------------------------------------
    # SLIDE 1: Title Slide
    # -----------------------------------------------------------------------
    s1 = prs.slides.add_slide(blank_layout)
    bg1 = s1.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, 0, prs.slide_width, prs.slide_height)
    bg1.fill.solid()
    bg1.fill.fore_color.rgb = COLOR_NAVY
    bg1.line.fill.background()

    tb1 = s1.shapes.add_textbox(Inches(1.0), Inches(1.8), Inches(11.3), Inches(4.0))
    tf1 = tb1.text_frame
    
    p = tf1.paragraphs[0]
    p.text = "CSE 3712: BIG DATA ANALYTICS — END-TERM PROJECT"
    p.font.size = Pt(14)
    p.font.bold = True
    p.font.color.rgb = COLOR_ACCENT
    p.space_after = Pt(14)

    p = tf1.add_paragraph()
    p.text = "Ball-by-Ball Match State Analytics & Dynamic Win Probability"
    p.font.size = Pt(32)
    p.font.bold = True
    p.font.color.rgb = COLOR_WHITE
    p.space_after = Pt(10)

    p = tf1.add_paragraph()
    p.text = "Distributed Processing across 11.5 Million Deliveries using HDFS, MapReduce, Hive & Spark MLlib"
    p.font.size = Pt(16)
    p.font.color.rgb = RGBColor(203, 213, 225)
    p.space_after = Pt(28)

    p = tf1.add_paragraph()
    p.text = "Course Evaluation Rubric: C9 (Final Project), C10 (Technical Depth), C11 (Innovation), C12 (Presentation), C13 (Contribution)"
    p.font.size = Pt(12)
    p.font.color.rgb = RGBColor(148, 163, 184)

    # -----------------------------------------------------------------------
    # SLIDE 2: Problem Definition & Motivation
    # -----------------------------------------------------------------------
    s2 = prs.slides.add_slide(blank_layout)
    add_header(s2, "Problem Definition & Motivation")
    tb2 = s2.shapes.add_textbox(Inches(0.8), Inches(1.6), Inches(11.7), Inches(5.2))
    tf2 = tb2.text_frame

    p = tf2.paragraphs[0]
    p.text = "The Core Challenge in Cricket Match-State Analytics:"
    p.font.size = Pt(16)
    p.font.bold = True
    p.font.color.rgb = COLOR_BLUE
    p.space_after = Pt(8)

    points2 = [
        ("Coarse State Representations: ", "Traditional methods (Duckworth-Lewis-Stern, WASP) reduce match context to simple overs remaining and wickets lost, ignoring current run rate, required rate pressure, momentum, and player form."),
        ("Static Pre-Match Bias: ", "Existing academic literature predominantly focuses on pre-match winner predictions based on historical win rates, failing to model real-time, ball-by-ball leverage shifts during run chases."),
        ("Scale & Compute Bottleneck: ", "Ball-by-ball cricket data here runs to about 11.5 million records. Single-machine Pandas workflows fail on memory limits during rolling window joins, requiring distributed big data architectures."),
        ("Probability Trust & Calibration: ", "Existing sports probability models rarely evaluate calibration. Quoted probabilities often exhibit systematic over-optimism, requiring explicit reliability evaluation (Brier Score, Log-Loss, ECE).")
    ]
    for bold_txt, norm_txt in points2:
        p = tf2.add_paragraph()
        run1 = p.add_run()
        run1.text = "• " + bold_txt
        run1.font.bold = True
        run1.font.size = Pt(14)
        run1.font.color.rgb = COLOR_TEXT_DARK
        run2 = p.add_run()
        run2.text = norm_txt
        run2.font.size = Pt(14)
        run2.font.color.rgb = COLOR_TEXT_MUTED
        p.space_after = Pt(12)

    # -----------------------------------------------------------------------
    # SLIDE 3: Literature Survey & Research Gaps
    # -----------------------------------------------------------------------
    s3 = prs.slides.add_slide(blank_layout)
    add_header(s3, "Literature Review & 10 Critical Research Gaps")
    tb3 = s3.shapes.add_textbox(Inches(0.8), Inches(1.5), Inches(11.7), Inches(5.4))
    tf3 = tb3.text_frame

    gaps = [
        ("Duckworth & Lewis (1998)", "Used only overs and wickets. Our project expands match states with RRR, CRR, run rate difference, and form."),
        ("Dean & Ghemawat (2004) - MapReduce", "General distributed computing. Our work applies MapReduce to cricket-specific phase bowler economy."),
        ("Thusoo et al. (2009) - Hive", "Batch warehousing. Our project pairs Hive SQL warehousing with Spark MLlib iterative ML pipelines."),
        ("Brooker & Hogan (2011) - WASP", "Dynamic programming without big data infrastructure. Our project builds a distributed HDFS/Spark pipeline."),
        ("Zaharia et al. (2012) - Spark", "General RDD framework. We implement PySpark ETL, window aggregations, and Spark MLlib pipelines."),
        ("Passi & Pandey (2018)", "Static pre-match predictions. Our model dynamically updates win probability after every single delivery."),
        ("Chakwate & Madhan (2020) - LSTM", "Small-scale LSTM without distributed storage. We benchmark distributed models on 11.5M deliveries."),
        ("Awan et al. (2021)", "Spark team score prediction. Our work extends to win probability, phase analysis, and player matchups."),
        ("Wickramasinghe (2022) - Survey", "Noted lack of ball-by-ball feature engineering. Our project focuses on rich, leakage-free feature creation."),
        ("Chakraborty et al. (2024)", "Evaluated 6 algorithms pre-match. Our work benchmarks classifiers in-match across identical held-out seasons.")
    ]
    p = tf3.paragraphs[0]
    p.text = "Literature Baseline vs Our Project Innovation:"
    p.font.size = Pt(15)
    p.font.bold = True
    p.font.color.rgb = COLOR_BLUE
    p.space_after = Pt(6)

    for author, gap in gaps[:5]:
        p = tf3.add_paragraph()
        r1 = p.add_run()
        r1.text = f"1. {author}: "
        r1.font.bold = True
        r1.font.size = Pt(12)
        r2 = p.add_run()
        r2.text = gap
        r2.font.size = Pt(12)
        p.space_after = Pt(4)

    for author, gap in gaps[5:]:
        p = tf3.add_paragraph()
        r1 = p.add_run()
        r1.text = f"2. {author}: "
        r1.font.bold = True
        r1.font.size = Pt(12)
        r2 = p.add_run()
        r2.text = gap
        r2.font.size = Pt(12)
        p.space_after = Pt(4)

    # -----------------------------------------------------------------------
    # SLIDE 4: Project Objectives
    # -----------------------------------------------------------------------
    s4 = prs.slides.add_slide(blank_layout)
    add_header(s4, "Project Objectives & Handout Requirement Mapping")
    tb4 = s4.shapes.add_textbox(Inches(0.8), Inches(1.5), Inches(11.7), Inches(5.4))
    tf4 = tb4.text_frame

    objectives = [
        ("Obj 1-3: Distributed Storage & ETL", "Ingest 22,818 nested JSON files to HDFS; execute PySpark ETL to create structured Parquet fact/dimension tables.", "DONE & VERIFIED"),
        ("Obj 4: Hadoop MapReduce Phase Job", "Implement Hadoop Streaming mapper/reducer to compute bowler economy across Powerplay, Middle, Death phases.", "DONE & VERIFIED"),
        ("Obj 5: Hive & Spark SQL Warehousing", "Construct 10 external Hive tables in database 'cricket' supporting ad-hoc queries and analytical partitioning.", "DONE & VERIFIED"),
        ("Obj 6-7: Phase & Pattern Analytics", "Analyze batting/bowling performance across phases, venue par baselines, and empirical toss outcome impacts.", "DONE & VERIFIED"),
        ("Obj 8: Spark MLlib Win Probability", "Train GBT, Logistic Regression, and Random Forest models on 1.36M training deliveries; evaluate on 1.2M held-out rows.", "DONE & VERIFIED"),
        ("Obj 9-11: Technology Benchmarking & Dashboard", "Compare MapReduce vs Spark compute paradigms; deliver 12-page interactive dashboard with real-time What-If simulator.", "DONE & VERIFIED"),
    ]

    for title, desc, status in objectives:
        p = tf4.add_paragraph()
        r1 = p.add_run()
        r1.text = f"• {title} [{status}]: "
        r1.font.bold = True
        r1.font.size = Pt(13)
        r1.font.color.rgb = COLOR_NAVY
        r2 = p.add_run()
        r2.text = desc
        r2.font.size = Pt(13)
        r2.font.color.rgb = COLOR_TEXT_MUTED
        p.space_after = Pt(10)

    # -----------------------------------------------------------------------
    # SLIDE 5: Dataset Scale
    # -----------------------------------------------------------------------
    s5 = prs.slides.add_slide(blank_layout)
    add_header(s5, "Cricsheet Ball-by-Ball Big Data Scale")
    tb5 = s5.shapes.add_textbox(Inches(0.8), Inches(1.5), Inches(11.7), Inches(5.4))
    tf5 = tb5.text_frame

    stats = [
        ("Total Match Records:", "22,818 complete cricket matches (19,703 limited-overs, 3,115 test matches)"),
        ("Total Deliveries Ingested:", "11,539,809 ball-by-ball records x 36 columns (6,033,360 limited-overs, 5,506,449 test)"),
        ("Target ML Training Volume:", "2,565,140 chase deliveries across 17,711 matches (158 rain-stopped chases are not modelled)"),
        ("Player Registry Coverage:", "594,171 player-match association records mapping on-field names to person IDs"),
        ("MapReduce Output Scale:", "33,180 aggregated bowler phase records with legal balls, runs, bowler's wickets, and dot balls"),
        ("Matchup Pairings Evaluated:", "1,173,395 head-to-head batter vs bowler pairings, by format family and pooled"),
        ("Label Distribution:", "Chasing team wins: 50.8% | Defending team wins: 49.2% (Perfect natural balance)")
    ]
    for lbl, val in stats:
        p = tf5.add_paragraph()
        r1 = p.add_run()
        r1.text = f"• {lbl} "
        r1.font.bold = True
        r1.font.size = Pt(14)
        r1.font.color.rgb = COLOR_NAVY
        r2 = p.add_run()
        r2.text = val
        r2.font.size = Pt(14)
        r2.font.color.rgb = COLOR_TEXT_MUTED
        p.space_after = Pt(12)

    # -----------------------------------------------------------------------
    # SLIDE 6: Distributed Architecture
    # -----------------------------------------------------------------------
    s6 = prs.slides.add_slide(blank_layout)
    add_header(s6, "End-to-End Big Data Architecture & Cluster Topology")
    tb6 = s6.shapes.add_textbox(Inches(0.8), Inches(1.5), Inches(11.7), Inches(5.4))
    tf6 = tb6.text_frame

    arch_points = [
        ("Storage Layer (Hadoop HDFS):", "Distributed file system hosting raw JSON inputs (`/data/raw/`), intermediate Parquet tables (`/data/processed/`), and trained ML models (`/data/models/`)."),
        ("Resource Management (YARN):", "Allocates container resources for distributed Hadoop Streaming MapReduce jobs across NodeManager instances (8GB configured memory)."),
        ("Batch Compute Layer (Hadoop MapReduce):", "Executes phase-wise bowler economy calculations via Python streaming mapper and reducer with composite keys (`bowler_id \t match_type \t phase`)."),
        ("Data Warehousing Layer (Apache Hive):", "Schema-on-read external tables in database `cricket` backed by PostgreSQL metastore, enabling analytical SQL queries."),
        ("In-Memory Analytics & ML (Apache Spark 3.1.1):", "Executes ETL flattening, complex rolling window feature engineering, model training (GBT, LR, RF), calibration, and scoring."),
        ("Application & Visualization (Streamlit / Altair):", "Interactive 12-page analytics dashboard supporting dual query pathways (live Hive Thrift vs local TSV cache) and live simulation.")
    ]
    for lbl, val in arch_points:
        p = tf6.add_paragraph()
        r1 = p.add_run()
        r1.text = f"• {lbl} "
        r1.font.bold = True
        r1.font.size = Pt(13)
        r1.font.color.rgb = COLOR_BLUE
        r2 = p.add_run()
        r2.text = val
        r2.font.size = Pt(13)
        r2.font.color.rgb = COLOR_TEXT_MUTED
        p.space_after = Pt(10)

    # -----------------------------------------------------------------------
    # SLIDE 7: PySpark ETL Pipeline
    # -----------------------------------------------------------------------
    s7 = prs.slides.add_slide(blank_layout)
    add_header(s7, "PySpark Distributed ETL & Schema Normalization")
    tb7 = s7.shapes.add_textbox(Inches(0.8), Inches(1.5), Inches(11.7), Inches(5.4))
    tf7 = tb7.text_frame

    etl_points = [
        ("Nested JSON Challenge:", "Cricsheet files nest data 4 levels deep: match -> info/innings -> overs -> deliveries -> runs/extras/wickets. Schema inference across 22k files is computationally prohibitive."),
        ("Explicit Schema Contract:", "Defined strict Spark StructTypes in `etl/schema_utils.py` eliminating schema drift and turning missing optional keys into nulls rather than failures."),
        ("Deterministic Ordering:", "Used `F.posexplode('inn.overs')` and `F.posexplode('ov.deliveries')` to produce an immutable, chronological `delivery_idx` within each over, resolving Cricsheet's re-bowled delivery ambiguity."),
        ("Target Fact & Dimension Outputs:", "Generated columnar Snappy-compressed Parquet tables: `deliveries` (11,539,809 rows x 36 cols), `matches` (22.8k rows x 26 cols), and `player_registry` (594k rows x 3 cols)."),
        ("MapReduce TSV Export:", "Extracted a limited-overs tab-separated feed (`/data/mapreduce_input/deliveries_tsv`) formatted specifically for Hadoop Streaming MapReduce.")
    ]
    for lbl, val in etl_points:
        p = tf7.add_paragraph()
        r1 = p.add_run()
        r1.text = f"• {lbl} "
        r1.font.bold = True
        r1.font.size = Pt(14)
        r1.font.color.rgb = COLOR_NAVY
        r2 = p.add_run()
        r2.text = val
        r2.font.size = Pt(14)
        r2.font.color.rgb = COLOR_TEXT_MUTED
        p.space_after = Pt(12)

    # -----------------------------------------------------------------------
    # SLIDE 8: Hadoop MapReduce Phase Job
    # -----------------------------------------------------------------------
    s8 = prs.slides.add_slide(blank_layout)
    add_header(s8, "Hadoop MapReduce Bowler Phase Analytics")
    tb8 = s8.shapes.add_textbox(Inches(0.8), Inches(1.5), Inches(11.7), Inches(5.4))
    tf8 = tb8.text_frame

    mr_points = [
        ("Analytical Goal:", "Calculate bowler economy rate, bowling strike rate, and dot-ball percentage segmented across Powerplay, Middle, and Death overs."),
        ("Streaming Mapper (`mapreduce/mapper.py`):", "Emits composite key `(bowler_id, match_type, phase)` and value `(runs_conceded, legal_ball, wicket, dot_ball)`."),
        ("Cricket-Correct Charging Rules:", "Byes and legbyes are excluded from bowler runs; wides and no-balls are charged to the bowler but do NOT count as legal balls. Only the bowler's own wickets are credited (not run-outs or retirements). Dot balls are legal balls with zero runs conceded."),
        ("Streaming Reducer (`mapreduce/reducer.py`):", "Aggregates sums per composite key; computes `overs = balls / 6.0`, `economy = runs / overs`, `strike_rate = balls / wickets`, and `dot_ball_pct = 100 * dots / balls`."),
        ("Verification & Zero Mismatches:", "The job output (33,180 rows) was recomputed using PySpark (`mapreduce/verify_with_spark.py`) and recounted from the raw files — ZERO mismatches across all 33,180 rows.")
    ]
    for lbl, val in mr_points:
        p = tf8.add_paragraph()
        r1 = p.add_run()
        r1.text = f"• {lbl} "
        r1.font.bold = True
        r1.font.size = Pt(14)
        r1.font.color.rgb = COLOR_NAVY
        r2 = p.add_run()
        r2.text = val
        r2.font.size = Pt(14)
        r2.font.color.rgb = COLOR_TEXT_MUTED
        p.space_after = Pt(12)

    # -----------------------------------------------------------------------
    # SLIDE 9: Hive Data Warehousing
    # -----------------------------------------------------------------------
    s9 = prs.slides.add_slide(blank_layout)
    add_header(s9, "Apache Hive Data Warehousing & Analytical Queries")
    tb9 = s9.shapes.add_textbox(Inches(0.8), Inches(1.5), Inches(11.7), Inches(5.4))
    tf9 = tb9.text_frame

    hive_points = [
        ("Warehouse Architecture:", "Constructed database `cricket` in Apache Hive 2.3.2 with 10 external tables mapped directly to HDFS storage locations."),
        ("External Tables Implemented:", "`matches`, `deliveries`, `player_registry`, `bowler_economy_by_phase`, `win_probability_by_ball`, `wpa_by_ball`, `win_probability_calibrated`, `model_comparison`, `feature_importance`, `matchup_lookup`."),
        ("Partitioning Strategy:", "`deliveries` partitioned by `(format_group, match_type)` and `win_probability_by_ball` partitioned by `(match_type)` to optimize query partition pruning."),
        ("Partition Repair Invariant:", "Handled Hive's `MSCK REPAIR TABLE` requirement: tables populated by Spark post-training must execute partition repair before querying to discover new directories."),
        ("Ad-Hoc Analytical Queries:", "Hive queries extract phase economy rankings, batter vs bowler matchup records, and decile reliability aggregations for downstream dashboard consumption.")
    ]
    for lbl, val in hive_points:
        p = tf9.add_paragraph()
        r1 = p.add_run()
        r1.text = f"• {lbl} "
        r1.font.bold = True
        r1.font.size = Pt(14)
        r1.font.color.rgb = COLOR_BLUE
        r2 = p.add_run()
        r2.text = val
        r2.font.size = Pt(14)
        r2.font.color.rgb = COLOR_TEXT_MUTED
        p.space_after = Pt(12)

    # -----------------------------------------------------------------------
    # SLIDE 10: Feature Engineering & Leakage Prevention
    # -----------------------------------------------------------------------
    s10 = prs.slides.add_slide(blank_layout)
    add_header(s10, "Feature Engineering & Data Leakage Prevention")
    tb10 = s10.shapes.add_textbox(Inches(0.8), Inches(1.5), Inches(11.7), Inches(5.4))
    tf10 = tb10.text_frame

    feat_points = [
        ("Chronological Train/Test Split:", "Random splits leak deliveries from the same match across train and test sets, artificially inflating accuracy. We enforce a strict date split: seasons < 2021/22 for training (1.36M rows), seasons >= 2021/22 for testing (1.20M rows)."),
        ("Leakage-Free Rolling Player Form:", "Player form uses `Window.partitionBy('player_id').orderBy('match_date').rowsBetween(-10, -1)`. The `-1` upper bound guarantees that the match being predicted never enters its own form calculation."),
        ("Match State Features (10):", "Current score, wickets down, wickets remaining, balls remaining, current run rate, runs required, required run rate, run rate difference, resources left (balls x wickets), runs per wicket needed."),
        ("Recent Momentum Features (4):", "Runs and wickets in the last 12 and 30 balls, strictly excluding the current ball (`rowsBetween(-N, -1)`)."),
        ("Player Form Features (4):", "Striker strike rate and average, non-striker strike rate, and bowler economy over previous matches; match type is also an input."),
        ("Context Features (2):", "`is_female` (gender context) and `is_international` (competition level context).")
    ]
    for lbl, val in feat_points:
        p = tf10.add_paragraph()
        r1 = p.add_run()
        r1.text = f"• {lbl} "
        r1.font.bold = True
        r1.font.size = Pt(13)
        r1.font.color.rgb = COLOR_NAVY
        r2 = p.add_run()
        r2.text = val
        r2.font.size = Pt(13)
        r2.font.color.rgb = COLOR_TEXT_MUTED
        p.space_after = Pt(10)

    # -----------------------------------------------------------------------
    # SLIDE 11: Model Comparison
    # -----------------------------------------------------------------------
    s11 = prs.slides.add_slide(blank_layout)
    add_header(s11, "Machine Learning Model Benchmark (Spark MLlib)")
    tb11 = s11.shapes.add_textbox(Inches(0.8), Inches(1.5), Inches(11.7), Inches(5.4))
    tf11 = tb11.text_frame

    p = tf11.paragraphs[0]
    p.text = "Benchmark Results on 1,201,560 Identical Held-Out Deliveries (Seasons 2021/22 onward):"
    p.font.size = Pt(15)
    p.font.bold = True
    p.font.color.rgb = COLOR_BLUE
    p.space_after = Pt(10)

    comp_results = [
        ("Logistic Regression (maxIter=100):", "ROC-AUC: 0.9172 | Brier: 0.1170 | Log-Loss: 0.3629 | ECE: 0.0106 | Accuracy: 82.9% | Train: 19s (BEST MODEL)"),
        ("Gradient-Boosted Trees (60 trees, depth 5):", "ROC-AUC: 0.9158 | Brier: 0.1183 | Log-Loss: 0.3670 | ECE: 0.0154 | Accuracy: 82.8% | Train: 79s (PRODUCTION)"),
        ("Random Forest (100 trees, depth 8):", "ROC-AUC: 0.9083 | Brier: 0.1245 | Log-Loss: 0.3921 | ECE: 0.0333 | Accuracy: 82.1% | Train: 57s"),
    ]
    for m_name, m_stats in comp_results:
        p = tf11.add_paragraph()
        r1 = p.add_run()
        r1.text = f"• {m_name}\n  "
        r1.font.bold = True
        r1.font.size = Pt(14)
        r1.font.color.rgb = COLOR_NAVY
        r2 = p.add_run()
        r2.text = m_stats
        r2.font.size = Pt(14)
        r2.font.color.rgb = COLOR_TEXT_MUTED
        p.space_after = Pt(8)

    p = tf11.add_paragraph()
    p.text = "Key Academic Takeaway: Logistic Regression is marginally superior to GBT and wins 9 of 10 held-out seasons on Log-Loss. Likely reason: our domain feature engineering (RRR, run rate difference, resources left) already captures the non-linear dynamics. The metric gain from the 2026-11-28 data fix comes from counting 5-ball overs correctly, not from the recovered rain-affected matches."
    p.font.size = Pt(13)
    p.font.italic = True
    p.font.color.rgb = COLOR_TEXT_DARK

    # -----------------------------------------------------------------------
    # SLIDE 12: Calibration & WPA
    # -----------------------------------------------------------------------
    s12 = prs.slides.add_slide(blank_layout)
    add_header(s12, "Probability Calibration & Win Probability Added (WPA)")
    tb12 = s12.shapes.add_textbox(Inches(0.8), Inches(1.5), Inches(11.7), Inches(5.4))
    tf12 = tb12.text_frame

    calib_points = [
        ("The Raw Calibration Problem:", "In the 45-85% predicted band the raw model still over-predicts chasing wins, by about 6 points (women's internationals), 3 (men's internationals) and 2 (women's club). Calibration aims to make '70%' mean a 70% win rate."),
        ("Isotonic Regression Post-Processing:", "Fit isotonic regression on the first 5 held-out seasons and evaluated on the last 5 unseen seasons. Reduced Log-Loss from 0.3660 to 0.3625 and Expected Calibration Error (ECE) from 0.0170 to 0.0100."),
        ("Probability Clipping [0.005, 0.995]:", "Avoids claiming absolute mathematical certainty during mid-match states; preserves metric neutrality while reflecting cricket reality."),
        ("Win Probability Added (WPA):", "Measures delivery impact: `WPA_t = P_t - P_{t-1}` from the chasing team's perspective. Positive WPA indicates batting leverage; negative WPA indicates bowling leverage."),
        ("Mathematical Telescoping Invariant:", "Verified across all 17,711 chases: `sum(WPA_t) == P_final - P_initial` with exactly 0.0 telescoping error.")
    ]
    for lbl, val in calib_points:
        p = tf12.add_paragraph()
        r1 = p.add_run()
        r1.text = f"• {lbl} "
        r1.font.bold = True
        r1.font.size = Pt(14)
        r1.font.color.rgb = COLOR_NAVY
        r2 = p.add_run()
        r2.text = val
        r2.font.size = Pt(14)
        r2.font.color.rgb = COLOR_TEXT_MUTED
        p.space_after = Pt(12)

    # -----------------------------------------------------------------------
    # SLIDE 13: Feature Importance & Context Discovery
    # -----------------------------------------------------------------------
    s13 = prs.slides.add_slide(blank_layout)
    add_header(s13, "Feature Importance & Context Bias Discovery")
    tb13 = s13.shapes.add_textbox(Inches(0.8), Inches(1.5), Inches(11.7), Inches(5.4))
    tf13 = tb13.text_frame

    p = tf13.paragraphs[0]
    p.text = "Group-Wise Permutation Importance (Rise in Held-Out Log-Loss When Scrambled):"
    p.font.size = Pt(14)
    p.font.bold = True
    p.font.color.rgb = COLOR_BLUE
    p.space_after = Pt(6)

    fi_ranks = [
        ("1. Chase Pressure (runs required, RRR, rate difference, runs/wicket):", "+0.764 GBT | +1.112 LR (DOMINANT FACTOR)"),
        ("2. Rolling Player Form (striker SR/avg, bowler economy):", "+0.018 GBT | +0.018 LR"),
        ("3. Context (Gender & Competition Level):", "+0.017 GBT | +0.025 LR"),
        ("4. Overs & Wickets in Hand (D/L-style resources):", "+0.016 GBT | +0.100 LR"),
        ("5. Scoreboard Basics (current score, CRR):", "+0.007 GBT | +0.029 LR"),
        ("6. Recent Momentum (runs/wickets last 12/30 balls):", "+0.002 GBT | +0.002 LR (MINIMAL IMPACT)")
    ]
    for grp, imp in fi_ranks:
        p = tf13.add_paragraph()
        r1 = p.add_run()
        r1.text = f"• {grp} "
        r1.font.bold = True
        r1.font.size = Pt(12)
        r2 = p.add_run()
        r2.text = imp
        r2.font.size = Pt(12)
        r2.font.color.rgb = COLOR_TEXT_MUTED
        p.space_after = Pt(4)

    p = tf13.add_paragraph()
    p.text = "Major Empirical Discovery: The 'era shift' hypothesis for over-optimism was debunked. Over-optimism was largely missing gender/level context while women's cricket doubled its share of data. Re-run on the fixed data (with vs without `is_female` and `is_international`): GBT Log-Loss 0.3714 to 0.3668 (-0.0046, 95% CI -0.0066 to -0.0025, 9 of 10 seasons); GBT 45-85% calibration gap +17.1 to +7.2 points for women's internationals (cut about 60%) and +10.9 to +2.9 for women's club (about 70%). Logistic Regression: -0.0057 (10 of 10 seasons), women's international gap +18.8 to +2.2. The production model's own gaps are on the calibration slide."
    p.font.size = Pt(12)
    p.font.italic = True
    p.font.color.rgb = COLOR_TEXT_DARK

    # -----------------------------------------------------------------------
    # SLIDE 14: Interactive Dashboard Walkthrough
    # -----------------------------------------------------------------------
    s14 = prs.slides.add_slide(blank_layout)
    add_header(s14, "Interactive Dashboard & Evaluation Demonstration")
    tb14 = s14.shapes.add_textbox(Inches(0.8), Inches(1.5), Inches(11.7), Inches(5.4))
    tf14 = tb14.text_frame

    demo_steps = [
        ("1. Architecture & Pipeline Telemetry:", "Demonstrates the live HDFS storage state, 11,539,809 deliveries, 33,180 MapReduce rows, and verified data health."),
        ("2. Dynamic Match Chase Explorer:", "Visualizes ball-by-ball win probability curve, WPA delivery swings, and the top 5 match turning points for any chase."),
        ("3. MapReduce Bowler Economy View:", "Ranks bowlers by economy and dot-ball percentage across Powerplay, Middle, and Death phases."),
        ("4. Batter vs Bowler Matchup Lookup:", "Evaluates 1.17M head-to-head records with sample-size reliability tiers and expected strike-rate z-scores."),
        ("5. Model Evaluation Scorecard:", "Displays the 3-model benchmark table, 10-decile calibration curves, and permutation feature importance."),
        ("6. What-If Chase Simulation Engine:", "T20, 120/4 chasing 180 with 36 balls left: Spark GBT gives 38.8% (men's international) and 29.1% (women's international); a labelled offline model is the fallback.")
    ]
    for stp, dsc in demo_steps:
        p = tf14.add_paragraph()
        r1 = p.add_run()
        r1.text = f"• {stp} "
        r1.font.bold = True
        r1.font.size = Pt(14)
        r1.font.color.rgb = COLOR_NAVY
        r2 = p.add_run()
        r2.text = dsc
        r2.font.size = Pt(14)
        r2.font.color.rgb = COLOR_TEXT_MUTED
        p.space_after = Pt(12)

    # -----------------------------------------------------------------------
    # SLIDE 15: Conclusion & Viva Readiness
    # -----------------------------------------------------------------------
    s15 = prs.slides.add_slide(blank_layout)
    add_header(s15, "Project Conclusion, Limitations & Viva Readiness")
    tb15 = s15.shapes.add_textbox(Inches(0.8), Inches(1.5), Inches(11.7), Inches(5.4))
    tf15 = tb15.text_frame

    concl_points = [
        ("Demonstrated Big Data Competence:", "Successfully designed, executed, and verified a 7-stage distributed pipeline over 11.5M records using HDFS, MapReduce, Hive, and Spark MLlib."),
        ("Rigorous Academic Methodology:", "Zero leakage (chronological split, rolling windows ending at -1); all 3 synopsis targets met (AUC 0.916, Brier 0.118, Log-Loss 0.367)."),
        ("Honest Scientific Limitations:", "Pseudo-distributed single-node Docker cluster (demonstrates architecture, not cluster speed-up); no live ball-by-ball feed; matchup sample sparsity prevents inclusion as an ML feature; 158 rain-stopped chases are not modelled; calibration bias remains for women's matches and men's internationals."),
        ("Ready for University Viva Defense:", "Comprehensive viva preparation covering Big Data architectural choices, leakage prevention, mathematical invariants, and individual member contributions.")
    ]
    for lbl, val in concl_points:
        p = tf15.add_paragraph()
        r1 = p.add_run()
        r1.text = f"• {lbl} "
        r1.font.bold = True
        r1.font.size = Pt(14)
        r1.font.color.rgb = COLOR_NAVY
        r2 = p.add_run()
        r2.text = val
        r2.font.size = Pt(14)
        r2.font.color.rgb = COLOR_TEXT_MUTED
        p.space_after = Pt(12)

    # Text boxes do not wrap by default; without this long lines run off the slide.
    for slide in prs.slides:
        for shape in slide.shapes:
            if shape.has_text_frame:
                shape.text_frame.word_wrap = True

    prs.save(str(OUTPUT_FILE))
    print(f"Presentation successfully created at: {OUTPUT_FILE}")


if __name__ == "__main__":
    create_deck()
