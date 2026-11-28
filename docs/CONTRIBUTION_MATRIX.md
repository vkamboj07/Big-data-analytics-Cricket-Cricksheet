# Group and Individual Contribution Matrix

**Course:** CSE 3712 – Big Data Analytics  
**Evaluation:** A3 End-Term Project Evaluation (Rubric Criterion C13: Individual Contribution and Learning)  
**Project:** Ball-by-Ball Match State Analytics & Dynamic Win Probability Prediction on Cricket Big Data  
**Repository:** `cricket-analytics-scaffold`

---

## 1. Project Roles and Responsibility Distribution

To satisfy academic rubric requirements for **C13 (Individual Contribution and Learning)**, the project work is organized into five specialized, interconnected technical roles.

| Role | Domain / Focus Area | Primary Deliverables & Modules |
|---|---|---|
| **Member 1: Big Data Architect & Infrastructure Lead** | Cluster orchestration, HDFS storage, YARN configuration, Docker services | `docker-compose.yml`, `hadoop.env`, `hdfs_scripts/`, cluster deployment, resource tuning |
| **Member 2: Distributed ETL & Data Pipeline Engineer** | Nested JSON parsing, PySpark ETL, data cleaning, schema validation | `etl/flatten_matches.py`, `etl/schema_utils.py`, Parquet fact/dimension tables |
| **Member 3: MapReduce & SQL Warehousing Engineer** | Hadoop Streaming MapReduce, phase analytics, Apache Hive DDL | `mapreduce/mapper.py`, `reducer.py`, `phase_utils.py`, `run_job.sh`, `hive/*.hql` |
| **Member 4: Machine Learning & Feature Engineer** | Spark MLlib model development, leakage guards, calibration, WPA | `features/*.py`, `ml/train_win_probability.py`, `compare_models.py`, `calibrate_win_probability.py` |
| **Member 5: Full-Stack Dashboard & Evaluation Lead** | Interactive application, data access layer, documentation, viva readiness | `dashboard/app.py`, `data_access.py`, `offline_scorer.py`, `tests/`, final report & slides |

---

## 2. Detailed Member Contribution Matrix

| Team Member | Assigned Role | Modules & Files Handled | Concrete Technical Contributions | Individual Understanding & Viva Defense Scope |
|---|---|---|---|---|
| **Vaibhav Kamboj** *(Lead Architect & Repo Owner)* | Infrastructure & Distributed Storage | `docker-compose.yml`<br>`hadoop.env`<br>`hdfs_scripts/00_init_hdfs_dirs.sh`<br>`hdfs_scripts/01_classify_and_upload.py`<br>`hdfs_scripts/01b_upload_from_manifest.sh`<br>`hdfs_scripts/02_verify_upload.sh` | • Configured 10-container Docker cluster (Hadoop 3.2.1, Spark 3.1.1, Hive 2.3.2).<br>• Resolved YARN NodeManager 8GB memory limits and auxiliary services.<br>• Managed HDFS ingestion of 22,818 raw JSON match files (~3.8 GB). | HDFS NameNode/DataNode architecture, block storage, YARN container allocation, memory tuning, and containerized reproducibility. |
| **Samaira** *(Full-Stack & Evaluation Lead)* | Full-Stack Dashboard, API & Testing | `dashboard/app.py`<br>`backend/main.py`<br>`dashboard/data_access.py`<br>`dashboard/offline_scorer.py`<br>`dashboard/generate_analytical_cache.py`<br>`tests/test_cricket_pipeline.py`<br>`docs/Big_Data_Cricket_Analytics_Final_Report.docx`<br>`presentation/` | • Built streamlined 5-module Streamlit analytics dashboard with ICC Top 10 team filtering, live 6-ball over simulator with player touch, responsive Altair charts and 1-on-1 player duel arena.<br>• Built FastAPI REST backend service with interactive Swagger UI.<br>• Created offline statistical inference engine for instant What-If chase scoring.<br>• Authored the automated verification suite (`tests/test_cricket_pipeline.py`, 25 tests).<br>• Prepared final presentation slides, Word report, and viva defense materials. | End-to-end pipeline integration, query caching strategies, live vs snapshot data access, mathematical invariants (WPA telescoping), REST APIs, and UI design. |
| **Team Member 3** | PySpark ETL & Schema Normalization | `etl/flatten_matches.py`<br>`etl/schema_utils.py`<br>`docker/spark-master.Dockerfile`<br>`docker/spark-worker.Dockerfile` | • Designed explicit Spark StructTypes eliminating schema drift across 22k files.<br>• Implemented `posexplode` for deterministic delivery sequences within overs.<br>• Produced columnar Parquet tables: `deliveries` (11.5M rows), `matches`, `player_registry`. | Spark execution plans, lazy evaluation, JSON exploding, schema drift handling, and columnar Parquet advantages over JSON/CSV. |
| **Team Member 4** | Hadoop MapReduce & Hive Warehousing | `mapreduce/mapper.py`<br>`mapreduce/reducer.py`<br>`mapreduce/phase_utils.py`<br>`mapreduce/run_job.sh`<br>`mapreduce/verify_with_spark.py`<br>`hive/01_..10_*.hql`<br>`hive/run_all.sh` | • Implemented streaming MapReduce job aggregating bowler economy across phases.<br>• Enforced cricket rules: wides/no-balls charged to bowler; byes/legbyes excluded.<br>• Created 10 external Hive tables in database `cricket`.<br>• Verified MapReduce against Spark with 0 mismatches across 33,180 rows. | MapReduce shuffle-and-sort, composite keys, partitioner options, Hive schema-on-read, partition repair (`MSCK REPAIR`), and Spark vs MapReduce trade-offs. |
| **Team Member 5** | Feature Engineering & Spark MLlib | `features/match_state_features.py`<br>`features/player_form_features.py`<br>`features/build_training_table.py`<br>`ml/train_win_probability.py`<br>`ml/compare_models.py`<br>`ml/calibrate_win_probability.py`<br>`ml/compute_wpa.py`<br>`ml/feature_importance.py` | • Engineered 18 match-state, momentum, and rolling player form features.<br>• Enforced leakage prevention: chronological train/test split and `rowsBetween(-10, -1)`.<br>• Built Spark MLlib pipeline (GBT, Logistic Regression, Random Forest).<br>• Achieved AUC 0.9158, Brier 0.1183, Log-Loss 0.3670 (production GBT) on 1.2M held-out rows.<br>• Implemented Isotonic calibration and Win Probability Added (WPA). | Preventing data leakage, vector assemblers, GBT vs Logistic Regression dynamics, Brier score, Log-Loss, ECE, and permutation feature importance. |

---

## 3. Course Outcomes (CO) Mapping

| Course Outcome | Description | Demonstrated Evidence in Project | Primary Owner(s) |
|---|---|---|---|
| **CO1** | Data acquisition from heterogeneous sources and visualization | Ingestion of 22,818 nested JSON match files into HDFS; interactive visualization across 5 dashboard modules. | Member 1, Member 2, Member 5 |
| **CO2** | Data processing, cleaning and statistical analysis of large datasets | Processing 11.5M deliveries with PySpark ETL and Hadoop MapReduce; null imputation and phase-wise statistical aggregation. | Member 2, Member 3 |
| **CO3** | Industry-oriented analytics projects and practical problem solving | Distributed machine learning with Spark MLlib, probability calibration, WPA turning-point analysis, and decision-support simulation. | Member 3, Member 4, Member 5 |

---

## 4. University Evaluation Checklist (Rubric Criteria C9–C13)

- [x] **C9 (Final Project):** Fully functional 5-module application with real data, live scoring, and verified outputs.
- [x] **C10 (Technical Depth):** Operational implementation of HDFS, MapReduce, Hive SQL, PySpark, and Spark MLlib.
- [x] **C11 (Innovation & Application):** Addressed 10 literature research gaps; dynamic in-match win probability; context bias discovery.
- [x] **C12 (Presentation & Communication):** 15-slide PowerPoint deck, structured 14-chapter project report, and demo script.
- [x] **C13 (Individual Contribution):** Clear role mapping, individual file ownership, and comprehensive viva preparation.
