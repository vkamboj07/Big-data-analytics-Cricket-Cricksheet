# Big Data Analytics: Ball-by-Ball Match State Analytics & Dynamic Win Probability Prediction

[![Big Data](https://img.shields.io/badge/Big%20Data-HDFS%20%7C%20MapReduce%20%7C%20Hive%20%7C%20PySpark-blue.svg)](#architecture)
[![Spark MLlib](https://img.shields.io/badge/Machine%20Learning-Spark%20MLlib%20(GBT%2C%20LR%2C%20RF)-orange.svg)](#machine-learning-pipeline)
[![Course](https://img.shields.io/badge/Course-CSE%203712%20Big%20Data%20Analytics-green.svg)](#course-outcomes--rubric-alignment)
[![Tests](https://img.shields.io/badge/Tests-10%2F10%20PASSING-brightgreen.svg)](#automated-testing--validation)

An enterprise-grade, academically defensible Big Data Analytics system built over the complete [Cricsheet](https://cricsheet.org) ball-by-ball cricket dataset (**22,818 matches**, **11,492,709 deliveries**, 3.8 GB JSON). The system dynamically estimates, **after every delivery of a run chase**, the calibrated probability of the chasing team winning, quantifies delivery leverage via **Win Probability Added (WPA)**, calculates phase-wise bowler economy using **Hadoop Streaming MapReduce**, provides **SQL warehousing via Apache Hive**, and serves insights through an **interactive 12-view analytics dashboard**.

---

## Table of Contents
1. [Course Outcomes & Rubric Alignment](#course-outcomes--rubric-alignment)
2. [Literature Survey & 10 Research Gaps](#literature-survey--10-research-gaps)
3. [Verified Dataset Scale & Characteristics](#verified-dataset-scale--characteristics)
4. [System Architecture](#system-architecture)
5. [End-to-End Big Data Pipeline](#end-to-end-big-data-pipeline)
   - [Stage 1: HDFS Ingestion](#stage-1-hdfs-ingestion)
   - [Stage 2: PySpark Distributed ETL](#stage-2-pyspark-distributed-etl)
   - [Stage 3: Hadoop Streaming MapReduce](#stage-3-hadoop-streaming-mapreduce)
   - [Stage 4: Apache Hive Data Warehousing](#stage-4-apache-hive-data-warehousing)
   - [Stage 5: Feature Engineering & Leakage Guards](#stage-5-feature-engineering--leakage-guards)
   - [Stage 6: Machine Learning Benchmark (Spark MLlib)](#stage-6-machine-learning-benchmark-spark-mllib)
   - [Stage 7: Calibration & Win Probability Added (WPA)](#stage-7-calibration--win-probability-added-wpa)
6. [Interactive Analytics Dashboard (12 Views)](#interactive-analytics-dashboard-12-views)
7. [Automated Testing & Validation](#automated-testing--validation)
8. [Setup, Prerequisites & Execution Guide](#setup-prerequisites--execution-guide)
9. [Honest Limitations](#honest-limitations)
10. [Viva Defense Preparation](#viva-defense-preparation)

---

## Course Outcomes & Rubric Alignment

This project is submitted for the **CSE 3712: Big Data Analytics** A3 End-Term Evaluation.

### Course Outcomes (CO)
- **CO1 (Data acquisition from heterogeneous sources & visualization):** Ingested 22,818 nested JSON match files into HDFS; visualized findings through 12 interactive dashboard views.
- **CO2 (Data processing, cleaning & statistical analysis of large datasets):** Processed 11.5M deliveries with PySpark ETL and Hadoop MapReduce; handled schema normalization, imputation, and phase aggregation.
- **CO3 (Industry-oriented analytics projects & practical problem solving):** Deployed a distributed machine learning pipeline with Spark MLlib, probability calibration, WPA turning-point analysis, and decision-support simulation.

### Evaluation Criteria (A3 Rubric)
| Criterion | Required Evidence | Project Implementation | Status |
|---|---|---|---|
| **C9: Final Project** | Fully functional application | 12-page Streamlit application with live scoring, dual data access, and verified cache | **COMPLETED** |
| **C10: Technical Depth** | HDFS, MapReduce, Hive, PySpark, MLlib | Operational 7-stage distributed pipeline spanning the entire Hadoop/Spark ecosystem | **COMPLETED** |
| **C11: Innovation** | Research gaps & practical application | Real-time in-match probabilities, leakage-free rolling form, context bias discovery | **COMPLETED** |
| **C12: Presentation** | PPT slides & live demonstration | 15-slide PowerPoint deck (`.pptx`), markdown slides, and 5-minute demo script | **COMPLETED** |
| **C13: Contribution** | Individual understanding & matrix | Clear role matrix (`docs/CONTRIBUTION_MATRIX.md`), 25 viva Q&As, individual ownership | **COMPLETED** |

---

## Literature Survey & 10 Research Gaps

Our methodology addresses 10 literature-derived research gaps:

| Reference | Scope in Literature | Research Gap Identified | Our Project Innovation |
|---|---|---|---|
| **Duckworth & Lewis (1998)** | Rain rule target resetting | Uses only overs left and wickets lost | Expands state to RRR, CRR, rate difference, resources left, and rolling form |
| **Dean & Ghemawat (2004)** | MapReduce programming model | General-purpose distributed compute | Applied MapReduce to cricket-specific phase bowler economy (legal balls, dot balls) |
| **Thusoo et al. (2009)** | Apache Hive SQL warehousing | Batch SQL querying without iterative ML | Separates Hive analytical queries from iterative Spark MLlib learning |
| **Brooker & Hogan (2011–12)** | WASP model | Dynamic programming on limited scale | Built over a distributed HDFS + PySpark architecture on 11.5M balls |
| **Zaharia et al. (2012)** | Spark / Resilient Distributed Datasets | General distributed compute framework | Implemented PySpark ETL, rolling form windows, and MLlib classification |
| **Passi & Pandey (2018)** | Pre-match winner prediction | Static pre-match prediction | Dynamic in-match prediction updated after every single delivery |
| **Chakwate & Madhan (2020)** | LSTM ball-by-ball model | Deep learning on small dataset without distributed storage | Evaluated distributed models across 11.5M balls with leakage guards |
| **Awan et al. (2021)** | Spark team total prediction | Predicts final team scores only | Evaluates dynamic chase win probability, phase stats, and matchups |
| **Wickramasinghe (2022)** | Survey of 72 cricket ML studies | Found ball-by-ball feature engineering rare | Implemented 16 leakage-free match state, momentum, and form features |
| **Chakraborty et al. (2024)** | 6-algorithm comparison | Evaluated algorithms pre-match | Benchmarked GBT, LR, and RF in-match on 1.2M held-out deliveries |

---

## Verified Dataset Scale & Characteristics

All statistics are directly measured from the project repository:

| Metric | Measured Value | Notes |
|---|---|---|
| **Total Matches Ingested** | **22,818** | 19,703 limited-overs (ODI/T20), 3,115 test matches |
| **Total Deliveries Ingested** | **11,492,709** | 5,986,260 limited-overs, 5,506,449 test |
| **Scored Chase Deliveries** | **2,565,140** | 17,711 chases with defined target scores |
| **Unique Players in Registry** | **594,171** | Maps on-field match names to unique person IDs |
| **MapReduce Bowler Phase Rows** | **33,107** | Powerplay, Middle, Death economy & dot-ball stats |
| **Batter vs Bowler Matchups** | **1,168,224** | 290,684 qualified pairs ($\ge$ 12 balls) |
| **Chronological Train Rows** | **1,363,580** | Seasons prior to 2021/22 |
| **Held-Out Test Rows** | **1,201,560** | Seasons 2021/22 onward (unseen test set) |
| **Class Balance** | **50.8% / 49.2%** | Chasing team wins vs defending team wins |

---

## System Architecture

```mermaid
flowchart LR
  A[Raw Cricsheet JSON<br/>22,818 Matches / 3.8GB] --> B[Hadoop HDFS<br/>/data/raw/]
  B --> C[PySpark Distributed ETL<br/>JSON to Columnar Parquet]
  C --> D[(Processed Tables<br/>deliveries, matches, registry)]
  D --> E[Hadoop Streaming MapReduce<br/>Bowler Phase Economy]
  D --> F[PySpark Feature Engineering<br/>State, Momentum, Rolling Form]
  F --> G[(Chase Training Table<br/>2,565,140 Rows)]
  G --> H[Spark MLlib Distributed ML<br/>GBT, Logistic Reg, Random Forest]
  H --> I[Calibration & WPA Engine<br/>Isotonic, P_t - P_t-1]
  E --> J[(Hive Data Warehouse<br/>Database 'cricket')]
  D --> J
  I --> J
  J --> K[Interactive Dashboard<br/>Live Hive & Snapshot Cache]
  H --> L[What-If Simulation Engine] --> K
```

---

## End-to-End Big Data Pipeline

### Stage 1: HDFS Ingestion
- Uploads raw Cricsheet JSON files into HDFS storage under `/data/raw/limited_overs` and `/data/raw/tests`.
- Script: `hdfs_scripts/01b_upload_from_manifest.sh` driven by `upload_manifest.csv`.

### Stage 2: PySpark Distributed ETL
- Transforms nested JSON into columnar Snappy-compressed Parquet.
- Enforces an explicit StructType schema in `etl/schema_utils.py` to eliminate schema inference overhead.
- Script: `etl/flatten_matches.py` produces:
  - `/data/processed/deliveries` (11,492,709 rows x 35 columns)
  - `/data/processed/matches` (22,818 rows x 26 columns)
  - `/data/processed/player_registry` (594,171 rows x 3 columns)
  - `/data/mapreduce_input/deliveries_tsv` (Limited-overs feed for MapReduce)

### Stage 3: Hadoop Streaming MapReduce
- Computes bowler economy, wickets, and dot-ball percentage across **Powerplay**, **Middle**, and **Death** overs.
- **Charging Rules:**
  - Byes & legbyes are excluded from bowler runs conceded.
  - Wides & no-balls are charged to the bowler but do not count as legal balls.
  - Dot balls are legal deliveries on which zero runs are conceded.
- **Verification:** The 33,107 output rows were independently recomputed in Spark (`mapreduce/verify_with_spark.py`) — **Zero mismatches across all 33k rows**.

### Stage 4: Apache Hive Data Warehousing
- 10 external tables in database `cricket` mapped to HDFS Parquet and TSV files.
- Tables: `matches`, `deliveries`, `player_registry`, `bowler_economy_by_phase`, `win_probability_by_ball`, `wpa_by_ball`, `win_probability_calibrated`, `model_comparison`, `feature_importance`, `matchup_lookup`.

### Stage 5: Feature Engineering & Leakage Guards
- **Strict Leakage Prevention:**
  - Date split: Seasons < 2021/22 for training, $\ge$ 2021/22 for testing.
  - Rolling player form: `Window.partitionBy('player_id').orderBy('match_date').rowsBetween(-10, -1)`. Upper bound `-1` guarantees the match being predicted never enters its own form calculation.
  - Momentum: Runs and wickets in last 12 and 30 balls (`rowsBetween(-N, -1)`).
- Derived features: Current run rate, required run rate, run rate difference, resources left ($balls \times wickets$), runs per wicket needed, `is_female`, `is_international`.

### Stage 6: Machine Learning Benchmark (Spark MLlib)
Evaluated on **1,201,560 identical held-out deliveries**:

| Model | ROC-AUC | Brier Score | Log-Loss | ECE | Accuracy | F1 Score | Train Time |
|---|---|---|---|---|---|---|---|
| **Logistic Regression** | **0.9140** | **0.1192** | **0.3698** | **0.0093** | **82.6%** | **0.8211** | **19 s** |
| **Gradient-Boosted Trees** | 0.9133 | 0.1201 | 0.3727 | 0.0164 | 82.5% | 0.8198 | 73 s |
| **Random Forest** | 0.9054 | 0.1264 | 0.3974 | 0.0333 | 81.9% | 0.8129 | 55 s |

- **Synopsis Targets Met:** AUC $\ge$ 0.82 (0.9133), Brier $\le$ 0.18 (0.1201), Log-Loss $\le$ 0.50 (0.3727).
- **Finding:** Logistic Regression matches or edges GBT because our feature engineering captures domain non-linearities.

### Stage 7: Calibration & Win Probability Added (WPA)
- **Isotonic Calibration:** Corrected systematic 4-6 point over-optimism in mid-range probabilities. ECE reduced from 0.0188 to 0.0108.
- **Probability Clipping:** Bound within $[0.005, 0.995]$ to avoid claiming false certainty.
- **Win Probability Added (WPA):** $WPA_t = P_t - P_{t-1}$.
- **Telescoping Invariant:** Verified $\sum WPA_t = P_{final} - P_{initial}$ with 0.0 error across all 17,711 chases.

---

## Interactive Analytics Dashboard (12 Views)

Launch the dashboard:
```bash
./venv/Scripts/python.exe -m streamlit run dashboard/app.py --server.port 8501
```

### Supported Views:
1. **Overview & Architecture:** Pipeline status, KPIs, research gap summary, and cluster topology.
2. **Match Explorer:** Innings scorecard, run progression, and match outcomes.
3. **Dynamic Win Probability & WPA:** Delivery-by-delivery win probability curve, WPA swing bars, and top 5 match turning points.
4. **Batting Analytics:** Leaderboards, Strike Rate vs Average scatter plots, and boundary metrics.
5. **Bowling Analytics & Economy:** MapReduce phase economy rankings, dot-ball %, and bowling averages.
6. **Match Phase Analysis:** Comparative breakdown of Powerplay, Middle, and Death overs across T20 and ODI formats.
7. **Player Analytics Deep-Dive:** Comprehensive profile and leakage-free form analysis for any player.
8. **Head-to-Head & Matchups:** 1.17M batter vs bowler pairings with sample-size reliability tiers.
9. **Venue & Toss Analytics:** Venue par rates, chase success rates, and empirical toss association vs causation analysis.
10. **Big Data Pipeline Monitoring:** Verified row counts, storage paths, and data quality telemetry.
11. **Model Evaluation & Scorecard:** 3-model benchmark table, 10-decile reliability curves, and permutation feature importance.
12. **What-If Win Simulator:** Interactive chase simulator with dynamic context switches (Men's/Women's, International/Club).

---

## Automated Testing & Validation

The project includes an automated test suite verifying data integrity, cricket rules, and mathematical invariants:

```bash
./venv/Scripts/python.exe -m unittest tests/test_cricket_pipeline.py -v
```

### Verified Tests (10/10 PASSING):
- `test_01_raw_json_parsing`: Verifies JSON structure and mandatory metadata keys.
- `test_02_phase_classification`: Verifies T20 (0-5, 6-14, 15+) and ODI (0-9, 10-39, 40+) phase boundaries.
- `test_03_mapreduce_mapper_invariants`: Verifies legal ball rules, bye exclusions, and dot-ball definitions.
- `test_04_mapreduce_reducer_arithmetic`: Verifies economy, strike rate, and dot-ball percentage arithmetic.
- `test_05_player_form_leakage_guard`: Verifies `rowsBetween(-10, -1)` leakage guard in player form code.
- `test_06_wpa_telescoping_sum`: Verifies $\sum WPA = P_{final} - P_{initial}$ invariant.
- `test_07_calibration_clipping_bounds`: Verifies probability clipping within $[0.005, 0.995]$.
- `test_08_data_cache_integrity`: Verifies presence and row validity of all 12 snapshot TSV files.
- `test_09_offline_scorer_benchmark_states`: Verifies offline inference engine against Spark benchmark states.
- `test_10_dashboard_views_render`: Verifies that Streamlit AppTest renders all 12 views without exceptions.

---

## Setup, Prerequisites & Execution Guide

### Prerequisites
- Windows 10/11 or Linux
- Python 3.13 or 3.14 (Virtualenv provided in `venv/`)
- *(Optional for live cluster execution)* Docker Desktop with WSL2

### Execution Modes:
1. **Standalone Offline Mode (Immediate Demo):**
   - The virtual environment in `venv/` is fully operational with Streamlit, Pandas, NumPy, Scikit-learn, etc.
   - Run tests: `./venv/Scripts/python.exe -m unittest tests/test_cricket_pipeline.py -v`
   - Run dashboard: `./venv/Scripts/python.exe -m streamlit run dashboard/app.py`
2. **Distributed Docker Cluster Mode (When Docker Desktop is Active):**
   ```bash
   docker compose up -d --build
   export MSYS_NO_PATHCONV=1
   # Execute full pipeline scripts in order as outlined in docs/RUNNING.md
   ```

---

## Honest Limitations

1. **Pseudo-Distributed Cluster:** Runs a 10-container cluster on a single host. Demonstrates full architectural integration, but not physical cluster scalability or fault tolerance.
2. **Historical Batch Analysis:** Trained on historical deliveries; no real-time live match streaming feed is attached.
3. **Matchup Sparsity:** 83% of T20 batter-bowler pairings have fewer than 12 balls. Matchups are kept as a browsable lookup with reliability tiers, deliberately excluded from the ML feature vector to prevent overfitting.
4. **Residual Calibration Bias:** After adding context features, women's matches still exhibit ~5 point over-optimism in mid-range probabilities due to boundary velocity differences.

---

## Viva Defense Preparation

### Key Questions & Answers:
1. **Why is Big Data technology required?**  
   *Answer:* The Cricsheet dataset contains 11.5M deliveries and 22.8k files. Complex joins (rolling form windows over 594k players) cause memory exhaustion in single-machine Pandas. HDFS provides scalable distributed storage, MapReduce enables one-pass aggregation, and Spark enables distributed in-memory pipeline execution.
2. **How is data leakage strictly prevented?**  
   *Answer:* (1) A chronological split partitions training (seasons < 2021/22) from testing (seasons $\ge$ 2021/22), preventing deliveries from the same match appearing on both sides. (2) Rolling player form uses `rowsBetween(-10, -1)`, ensuring the upper bound `-1` excludes the match being predicted.
3. **Why does Logistic Regression perform as well as Gradient-Boosted Trees?**  
   *Answer:* Our engineered features (required run rate, run rate difference, resources left) already capture the physical non-linearities of a run chase. In such rich feature spaces, linear classifiers with sigmoid activation perform on par with tree ensembles while training in one-fourth the time.
4. **What is the empirical finding regarding toss advantage?**  
   *Answer:* Across 2,409 matches, the toss winner won 49.4% of matches — indistinguishable from random chance. Feature importance analysis confirms that once match state is known, toss decision provides zero predictive gain.
5. **What is Win Probability Added (WPA) and its key invariant?**  
   *Answer:* $WPA_t = P_t - P_{t-1}$. Because it is a telescoping sum, the sum of all WPA values across an innings exactly equals the final probability minus the initial probability ($\sum WPA = P_{final} - P_{start}$), verified with 0.0 error across all 17,711 chases.

---

## Repository Authors & Course Team
- **Course:** CSE 3712 Big Data Analytics
- **Repository:** `cricket-analytics-scaffold`
- **Contribution Matrix:** See [`docs/CONTRIBUTION_MATRIX.md`](docs/CONTRIBUTION_MATRIX.md)
- **Final Report:** See [`docs/PROJECT_REPORT.md`](docs/PROJECT_REPORT.md)
- **Presentation Deck:** See [`presentation/Big_Data_Cricket_Analytics_Final_Presentation.pptx`](presentation/Big_Data_Cricket_Analytics_Final_Presentation.pptx)
