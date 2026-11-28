# Big Data Cricket Analytics: Final Presentation Slides

**Course:** CSE 3712 – Big Data Analytics  
**Evaluation:** A3 End-Term Project Presentation & Live Demonstration  
**Project:** Ball-by-Ball Match State Analytics & Dynamic Win Probability Prediction  
**Dataset:** Cricsheet (22,818 Matches, ~11.5M Deliveries)  
**Technologies:** Hadoop HDFS, YARN, MapReduce (Streaming), Hive SQL, PySpark, Spark MLlib, Streamlit  

---

## Slide 1: Title & Overview
- **Project Title:** Ball-by-Ball Match State Analytics & Dynamic Win Probability Prediction on Cricket Big Data
- **Domain:** Sports Analytics & Distributed Big Data Computing
- **Scale:** 22,818 Matches (~11.5 Million Deliveries, 3.8 GB Raw JSON)
- **Course & Rubric:** CSE 3712 End-Term Evaluation (Criteria C9–C13)
- **Core Stack:** HDFS + YARN + Hadoop Streaming MapReduce + Apache Hive + PySpark / Spark MLlib + Streamlit

---

## Slide 2: Problem Definition & Motivation
- **The Core Dilemma:** A cricket match can swing on a single delivery (a wicket, boundary, or dot ball), yet standard public tools evaluate match states coarsely.
- **Limitations of Existing Tools:**
  - *Duckworth-Lewis-Stern (DLS):* Uses only overs remaining and wickets lost; ignores run rates, momentum, player form, and venue context.
  - *WASP (Brooker & Hogan):* Historical dynamic programming without big data architecture or probability calibration.
- **The Big Data Challenge:** 11.5 million ball records cannot be efficiently analyzed or joined using single-machine spreadsheets or in-memory Pandas without memory exhaustion.
- **The Trust Challenge:** Stated probabilities are often uncalibrated and over-optimistic.

---

## Slide 3: Literature Survey & 10 Research Gaps
1. **Duckworth & Lewis (1998):** Overs and wickets only. *Our Project:* Expands state with required run rate, run rate difference, and rolling form.
2. **Dean & Ghemawat (2004) – MapReduce:** General distributed compute. *Our Project:* Applies MapReduce to cricket-specific bowler phase economy.
3. **Thusoo et al. (2009) – Hive:** Batch data warehousing. *Our Project:* Integrates Hive SQL with Spark MLlib iterative ML pipelines.
4. **Brooker & Hogan (2011–12) – WASP:** No distributed big data pipeline. *Our Project:* Full HDFS, MapReduce, Hive, Spark stack.
5. **Zaharia et al. (2012) – Spark:** General framework. *Our Project:* PySpark ETL, rolling form windows, and distributed MLlib classification.
6. **Passi & Pandey (2018):** Static pre-match prediction. *Our Project:* Real-time, delivery-by-delivery win probability updates.
7. **Chakwate & Madhan (2020):** Small-scale LSTM without distributed storage. *Our Project:* Benchmarks models across 11.5M deliveries.
8. **Awan et al. (2021):** ODI score prediction. *Our Project:* Extends to win probability, phase-wise metrics, and player matchups.
9. **Wickramasinghe (2022):** Found ball-by-ball feature engineering rare. *Our Project:* Rich, leakage-free feature engineering.
10. **Chakraborty et al. (2024):** 6-classifier pre-match evaluation. *Our Project:* In-match benchmark on 1.2M held-out deliveries.

---

## Slide 4: Project Objectives & Handout Mapping
- **Objective 1–3:** Ingest 22,818 JSON files to HDFS; execute PySpark ETL to create structured Parquet fact/dimension tables. *(Status: VERIFIED)*
- **Objective 4:** Implement Hadoop MapReduce job for bowler economy across Powerplay, Middle, Death phases. *(Status: VERIFIED)*
- **Objective 5:** Construct 10 external Hive tables in database `cricket`. *(Status: VERIFIED)*
- **Objective 6–7:** Analyze phase performance, venue par rates, and toss impact. *(Status: VERIFIED)*
- **Objective 8:** Train and evaluate Spark MLlib models (GBT, LR, RF) on 1.2M held-out deliveries. *(Status: VERIFIED)*
- **Objective 9–11:** Deliver 5-module interactive dashboard with a What-If chase simulator. *(Status: VERIFIED)*

---

## Slide 5: Big Data Dataset Scale (Cricsheet)
- **Total Matches Ingested:** 22,818 (19,703 limited-overs, 3,115 test matches)
- **Total Deliveries Ingested:** 11,539,809 ball-by-ball records x 36 columns (6,033,360 limited-overs, 5,506,449 test)
- **Chase Deliveries Scored:** 2,565,140 deliveries across 17,711 chases with target scores (the 158 rain-stopped chases are not modelled)
- **Player Registry:** 594,171 player-match association records
- **MapReduce Output Scale:** 33,180 aggregated bowler phase records
- **Head-to-Head Matchups:** 1,173,395 batter-bowler pairings
- **Label Balance:** 50.8% chasing team wins vs 49.2% defending team wins (natural balance)

---

## Slide 6: Distributed Architecture & Pipeline
- **Storage Layer:** Hadoop HDFS (`/data/raw/`, `/data/processed/`, `/data/models/`)
- **Resource Management:** Apache YARN (NodeManager with 8GB RAM for streaming jobs)
- **Batch Processing:** Hadoop Streaming MapReduce (Python mapper & reducer)
- **Data Warehousing:** Apache Hive 2.3.2 (Database `cricket`, 10 external tables)
- **Distributed In-Memory Compute:** Apache Spark 3.1.1 / PySpark (ETL, window features, MLlib)
- **Visualization:** Streamlit 1.63 + Altair (5 interactive modules with live Hive & TSV cache support)

---

## Slide 7: PySpark ETL Pipeline & Normalization
- **The Challenge:** Nested JSON structures with variable depth (match -> info/innings -> overs -> deliveries -> runs/extras/wickets).
- **The Solution:** Explicit StructType schemas in `etl/schema_utils.py` eliminating schema drift.
- **Deterministic Ordering:** `F.posexplode` generates an immutable `delivery_idx` resolving Cricsheet's re-bowled delivery ambiguity.
- **Target Fact/Dimension Tables:** Columnar Snappy-compressed Parquet:
  - `deliveries` (11,539,809 rows x 36 columns)
  - `matches` (22.8k rows x 26 columns)
  - `player_registry` (594k rows x 3 columns)

---

## Slide 8: Hadoop MapReduce Phase Job
- **Analytical Objective:** Compute bowler economy, wickets, and dot-ball % across Powerplay, Middle, and Death phases.
- **Streaming Mapper:** Emits composite key `(bowler_id, match_type, phase)` and value `(runs_conceded, legal_ball, wicket, dot_ball)`.
- **Cricket Rules Enforced:**
  - Byes & legbyes excluded from bowler runs.
  - Wides & no-balls charged to bowler, but do not increment legal balls.
  - Only the bowler's own wickets are credited (bowled, caught, lbw, stumped, caught and bowled, hit wicket); run-outs and retirements are not.
  - Dot balls are legal balls with zero runs charged.
- **Streaming Reducer:** Aggregates totals; computes economy, strike rate, and dot-ball %.
- **Independent Verification:** Output (33,180 rows) independently recomputed in Spark (`mapreduce/verify_with_spark.py`) and recounted from the raw files — **Zero mismatches across all 33,180 rows**.

---

## Slide 9: Apache Hive Warehousing
- **Database:** `cricket`
- **Tables (10):** `matches`, `deliveries`, `player_registry`, `bowler_economy_by_phase`, `win_probability_by_ball`, `wpa_by_ball`, `win_probability_calibrated`, `model_comparison`, `feature_importance`, `matchup_lookup`.
- **Partitioning:** `deliveries` partitioned by `(format_group, match_type)`; `win_probability_by_ball` by `(match_type)`.
- **Partition Repair:** Resolved Hive's `MSCK REPAIR TABLE` requirement to discover Spark-written partitions.

---

## Slide 10: Feature Engineering & Leakage Prevention
- **Chronological Train/Test Split:** Train on seasons < 2021/22 (1,363,580 rows); test on seasons >= 2021/22 (1,201,560 rows). Random split would leak deliveries from the same match.
- **Leakage-Free Rolling Form:** `Window.partitionBy('player_id').orderBy('match_date').rowsBetween(-10, -1)`. The `-1` upper bound guarantees the match being predicted never enters its own form calculation.
- **Features (20 numeric, plus match type):**
  - *Match State (10):* score, wickets down/remaining, balls remaining, CRR, runs required, RRR, run rate difference, resources left, runs per wicket needed.
  - *Momentum (4):* runs and wickets in last 12 and 30 balls (`rowsBetween(-N, -1)`).
  - *Player Form (4):* striker strike rate and average, non-striker strike rate, bowler economy over previous matches.
  - *Context (2):* `is_female` and `is_international`.

---

## Slide 11: Spark MLlib Model Benchmark
**Evaluated on 1,201,560 identical held-out deliveries (Seasons 2021/22 onward):**

| Model | ROC-AUC | Brier Score | Log-Loss | ECE | Accuracy | F1 Score | Train Time |
|---|---|---|---|---|---|---|---|
| **Logistic Regression** | **0.9172** | **0.1170** | **0.3629** | **0.0106** | **82.9%** | **0.8231** | **19 s** |
| **Gradient-Boosted Trees** | 0.9158 | 0.1183 | 0.3670 | 0.0154 | 82.8% | 0.8223 | 79 s |
| **Random Forest** | 0.9083 | 0.1245 | 0.3921 | 0.0333 | 82.1% | 0.8149 | 57 s |

- **All Synopsis Targets Met (production GBT):** AUC $\ge$ 0.82 (0.9158), Brier $\le$ 0.18 (0.1183), Log-Loss $\le$ 0.50 (0.3670).
- **Finding:** Logistic Regression matches or edges GBT (wins 9 of 10 held-out seasons on Log-Loss). Likely reason: our feature engineering (RRR, rate difference, resources left) already captures domain non-linearities.
- **Data Fix (2026-11-28):** The metric gain from this fix comes from counting 5-ball overs (The Hundred) correctly, **not** from the recovered rain-affected matches.

---

## Slide 12: Calibration & Win Probability Added (WPA)
- **The Raw Calibration Gap:** In the 45-85% band the raw model still over-predicts chasing wins, by about 6 points for women's internationals, 3 for men's internationals and 2 for women's club matches.
- **Isotonic Calibration:** Fitted on first 5 held-out seasons; evaluated on last 5 unseen seasons. Raw to isotonic: Log-Loss 0.3660 to 0.3625, ECE 0.0170 to 0.0100.
- **Probability Clipping [0.005, 0.995]:** Prevents false mathematical certainty in mid-match states.
- **Win Probability Added (WPA):** $WPA_t = P_t - P_{t-1}$. Measures ball-level leverage.
- **Mathematical Invariant:** $\sum WPA_t = P_{final} - P_{initial}$ verified across all 17,711 chases with 0.0 telescoping error.

---

## Slide 13: Feature Importance & Context Bias Discovery
- **Permutation Importance (Increase in Log-Loss when scrambled):**
  1. *Chase Pressure (runs required, RRR, rate diff, runs/wicket):* **+0.764** (DOMINANT)
  2. *Rolling Player Form:* +0.018
  3. *Who is Playing (Gender & Level):* +0.017
  4. *Overs & Wickets in Hand:* +0.016
  5. *Scoreboard (Score, CRR):* +0.007
  6. *Recent Momentum:* +0.002 (Minimal incremental value)
  - *Values are for the production GBT model.*
- **Empirical Context Discovery:** Debunked the "era shift" hypothesis: the over-optimism was largely missing gender/level context combined with women's cricket doubling its share of data. Re-run on the fixed data, adding `is_female` and `is_international` to GBT moved Log-Loss from 0.3714 to 0.3668 (-0.0046, 95% CI -0.0066 to -0.0025, better in 9 of 10 seasons).
  - *GBT 45-85% calibration gap:* women's international +17.1 to +7.2 points (cut about 60%), women's club +10.9 to +2.9 (about 70%).
  - *Logistic Regression:* Log-Loss -0.0057 (10 of 10 seasons); women's international gap +18.8 to +2.2 points.
  - *These come from a with/without retrain; the production model's own gaps are on Slide 12.*

---

## Slide 14: Interactive Dashboard & Demo Script
- **5 Interactive Modules:**
  1. Live Match Centre & Chase Dynamics (ICC Top 10 nations; win probability and WPA turning points)
  2. Player Arena & 1-on-1 Duel (records with reliability tiers; illustrative six-ball duel)
  3. What-If Match & Over Simulator (offline model; hand-set player effects, labelled as illustrations)
  4. Big Data Engine & Pipeline (recorded verification results)
  5. Model Performance & Evaluation (comparison, reliability curve, feature importance)
- **What-If, same chase state** (T20, 120/4 chasing 180 with 36 balls left):
  - Dashboard (offline model, men's international): **33.3%**.
  - Production Spark GBT through the API (`/api/predict`): **38.8%** men's international, **29.1%** women's international.

---

## Slide 15: Limitations, Conclusion & Viva Defense
- **Accomplishments:** Verified 7-stage distributed pipeline over 11.5M records; zero data leakage; targets exceeded.
- **Honest Limitations:**
  - Pseudo-distributed cluster on a single machine (demonstrates architecture, not horizontal speed-up).
  - Historical batch analytics only; no live ball feed.
  - Batter-bowler matchups are too sparse (880,529 of 1,173,395 pairs under 12 balls) to include as reliable ML features.
  - 158 rain-stopped chases are not modelled (their target was set after play stopped).
  - Calibration bias remains for women's matches and men's internationals.
- **Viva Readiness:** Prepared to explain MapReduce shuffle/sort, Spark lazy evaluation, leakage prevention proofs, calibration mathematics, and contribution breakdown.
