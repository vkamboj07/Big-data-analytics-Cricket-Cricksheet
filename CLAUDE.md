# CLAUDE.md - Ball-by-Ball Win Probability

Project context for anyone (human or Claude) picking this repo up. Records what is built, how to run it,
the traps already hit, and what is left. Numbers below were measured on this machine, not estimated.

## 1. What this project is

A distributed Big Data pipeline over the Cricsheet ball-by-ball dataset (22,818 matches, ~11.5M deliveries)
that produces a calibrated-ish, delivery-by-delivery **win probability for the chasing team**, plus
phase-wise bowler analytics and a Streamlit dashboard.

Stack: HDFS + YARN + Hadoop Streaming MapReduce + Hive + PySpark/Spark MLlib, run as a 10-container
Docker Compose cluster on a single Windows laptop. Hadoop 3.2.1, Hive 2.3.2, Spark 3.1.1 (BDE2020 images).

Why Docker: a real multi-service cluster on one machine, reproducible with one command. Native Hadoop/Spark
on Windows needs winutils shims and is painful.

## 2. Repo layout

| Path | Contents |
|---|---|
| `data/raw/all_json/` | 22,818 Cricsheet match JSONs, 3.8 GB (gitignored) |
| `hdfs_scripts/` | `00_init_hdfs_dirs.sh`, `01_classify_and_upload.py`, `01b_upload_from_manifest.sh` (new), `02_verify_upload.sh` |
| `etl/` | `flatten_matches.py`, `schema_utils.py` (JSON -> Parquet; also holds all HDFS path constants) |
| `mapreduce/` | `mapper.py`, `reducer.py`, `phase_utils.py`, `run_job.sh` (bowler economy by phase), `verify_with_spark.py` (independent check of the job) |
| `hive/` | `01..05_*.hql`, `run_all.sh` (database `cricket`) |
| `features/` | `match_state_features.py`, `player_form_features.py`, `build_training_table.py` |
| `ml/` | `train_win_probability.py`, `score_all_matches.py`, `predict_live_state.py` |
| `dashboard/` | `app.py` (5 modules), `data_access.py`, `export_snapshots.sh`, `generate_analytical_cache.py` (summaries + MapReduce reconciliation), `offline_scorer.py` + `train_offline_model.py` (dashboard what-if and API fallback), `data_cache/` (gitignored TSV snapshots) |
| `backend/` | `main.py`: FastAPI service over the same data functions; no authentication; the dashboard does not use it |
| `tests/` | `test_cricket_pipeline.py`: 25 local tests; none runs Spark |
| `notebooks/` | `Cricket_Win_Probability_Pipeline.ipynb`: pandas/scikit-learn walk-through on a random sample (default 2,500 matches; `SAMPLE_MATCHES=None` for all). Runs the real mapper/reducer and checks them against pandas; leakage checks on momentum and form; cache in `notebooks/cache/` (gitignored) |
| `docker/` | Custom Dockerfiles: nodemanager (python3), spark-master and spark-worker (numpy) |
| `docker-compose.yml`, `hadoop.env` | Cluster definition and Hadoop/YARN config |

## 3. Running it

```bash
docker compose up -d --build            # --build matters: 3 services are built, not pulled
export MSYS_NO_PATHCONV=1               # REQUIRED in Git Bash before any `docker exec` with a /path
docker exec namenode hdfs dfsadmin -safemode get   # wait for "OFF" before touching HDFS
```

Stages (full commands also in README.md). `SUBMIT` below is the Spark invocation that actually works:

```bash
SUBMIT="/spark/bin/spark-submit --driver-memory 6g \
  --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 \
  --py-files /workspace/etl/schema_utils.py"

docker exec namenode     bash    /workspace/hdfs_scripts/00_init_hdfs_dirs.sh
docker exec spark-master python3 /workspace/hdfs_scripts/01_classify_and_upload.py --dry-run   # writes manifest
docker exec namenode     bash    /workspace/hdfs_scripts/01b_upload_from_manifest.sh           # ~42 min (bind-mount cost)
docker exec spark-master $SUBMIT /workspace/etl/flatten_matches.py
bash mapreduce/run_job.sh
bash hive/run_all.sh
docker exec spark-master $SUBMIT /workspace/features/match_state_features.py   # then player_form_, build_training_table
docker exec spark-master $SUBMIT /workspace/ml/train_win_probability.py
docker exec spark-master $SUBMIT /workspace/ml/score_all_matches.py
docker exec hive-server beeline -u jdbc:hive2://localhost:10000/cricket -e "MSCK REPAIR TABLE win_probability_by_ball;"
bash dashboard/export_snapshots.sh
./venv/Scripts/python.exe -m streamlit run dashboard/app.py --server.port 8501
```

UIs: HDFS 9870 | YARN 8088 | Spark 8080 | HiveServer2 10000 (web 10002) | dashboard 8501.
Data lives in named Docker volumes, so `docker compose down` keeps HDFS data (do not add `-v`).

## 4. Verified state (measured)

| Item | Value |
|---|---|
| Matches in HDFS | 22,818 (19,703 limited-overs, 3,115 test) |
| `deliveries` rows / cols | 11,539,809 / 36 (6,033,360 limited-overs, 5,506,449 test) |
| `matches` / `player_registry` | 22,818 rows (26 cols) / 594,171 rows (3 cols) |
| MapReduce `bowler_economy_by_phase` | 33,180 rows x 11 columns (the last two are `dot_balls`, `dot_ball_pct`); all 12 format x phase combos populated; 235,013 bowler's wickets; league-wide dot-ball rate 47.55% (2,766,436 of 5,817,437 legal balls) |
| Hive tables (db `cricket`) | matches, deliveries, player_registry, bowler_economy_by_phase, win_probability_by_ball, wpa_by_ball, win_probability_calibrated, model_comparison, feature_importance, matchup_lookup (the opponent, venue and context evaluations are Parquet only) |
| `match_state` / `player_form` / training table | 6,033,360 / 411,168 / 2,565,140 rows (the training table leaves out the 158 rain-stopped chases) |
| Label balance | 50.8% / 49.2% (no imbalance problem) |
| Split | Chronological. Train = seasons before 2021/22 (1,363,580 rows); test = 2021/22 onward (1,201,560) |
| Model | `GBTClassifier` in a Spark ML pipeline; features are in-play state + rolling form + match_type + `is_female` + `is_international` (context features added in step 6b) |
| **Held-out metrics** | **AUC 0.9158, accuracy 0.8279, F1 0.8279, Brier 0.1183, Log-Loss 0.3670, ECE 0.0154** (before the 2026-11-28 data fix: AUC 0.9133, accuracy 0.8248, Brier 0.1201, Log-Loss 0.3727, ECE 0.0164, outputs kept in HDFS `/data/backup_pre_overs_fix`; before step 6b: AUC 0.9109, Log-Loss 0.3780, kept in `/data/backup_pre6b`) |
| Scored output | 2,565,140 balls across 17,711 matches in `win_probability_by_ball` |
| WPA output | `wpa_by_ball`, 2,565,140 rows; 17,711 null WPA (first ball of each chase); WPA range -0.775 to +0.897, mean ~0 |
| Calibration | `win_probability_calibrated` (2,565,140 rows) + saved model `/data/models/win_probability_isotonic`. Split column: train 1,363,580 / calibration 564,849 / evaluation 636,711 |
| **Calibration effect** (evaluation seasons 2024-2026 only) | Raw -> Isotonic(+clip): Brier 0.1181 -> 0.1179, Log-Loss 0.3660 -> 0.3625, ECE 0.0170 -> 0.0100, AUC 0.9164 -> 0.9163. Platt: ECE 0.0178 (no help). Before 6b the calibrator gained more (Log-Loss 0.3756 -> 0.3708, ECE 0.0220 -> 0.0069) |

All three synopsis targets (AUC >= 0.82, Brier <= 0.18, Log-Loss <= 0.50) are met on held-out data.
Always quote the held-out figures above for "unseen data" claims (the scored table also contains training seasons).

**Data fix of 2026-11-28** (all figures above are from after it). (1) `target.overs` was declared an integer, so 158
rain-affected matches (47,100 deliveries) had no deliveries anywhere in the pipeline. (2) Balls remaining assumed 6-ball
overs, giving The Hundred (5-ball overs) up to 120 balls instead of 100. (3) MapReduce credited every dismissal,
including run-outs, to the bowler. Held-out Log-Loss moved 0.3727 -> 0.3670, and ALL of that comes from fix (2): on the
29,440 held-out five-ball-over balls it fell 0.6533 -> 0.3986, while on the other 1,172,120 it was 0.3656 -> 0.3662
(very slightly worse). Do not present the gain as coming from the recovered matches. The raw 45-85% gap (predicted -
actual) for women's club cricket fell +0.052 -> +0.024, so part of the women's over-optimism reported in steps 5, 6 and
6b below was this ball-count bug; women's international (+0.067 -> +0.064) and men's international (+0.037 -> +0.031)
barely moved.

**Gender/level comparison re-run on the fixed data** (`ml/evaluate_context_features.py`, after rebuilding the opponent
and venue feature tables it joins). The finding HOLDS. Same held-out rows; baseline = no `is_female`/`is_international`.

| Model | Variant | AUC | Brier | Log-Loss | ECE | Change in Log-Loss (95% match-level CI) |
|---|---|---|---|---|---|---|
| GBT | baseline | 0.9138 | 0.1201 | 0.3714 | 0.0199 | |
| GBT | + context | 0.9158 | 0.1184 | 0.3668 | 0.0160 | -0.0046 [-0.0066, -0.0025], 9 of 10 seasons (before the fix -0.0056) |
| Logistic Regression | baseline | 0.9146 | 0.1196 | 0.3685 | 0.0198 | |
| Logistic Regression | + context | 0.9172 | 0.1170 | 0.3629 | 0.0106 | -0.0057 [-0.0082, -0.0031], 10 of 10 (before -0.0060) |
| Logistic Regression | + venue | 0.9193 | 0.1158 | 0.3586 | 0.0147 | -0.0099 [-0.0119, -0.0079], 10 of 10 (before -0.0092) |
| Logistic Regression | + context + venue | 0.9187 | 0.1159 | 0.3597 | 0.0107 | on top of context -0.0032 [-0.0043, -0.0021], 9 of 10 (before -0.0026) |

Raw 45-85% gap (predicted - actual), baseline -> + context:

| Segment | GBT | Logistic Regression |
|---|---|---|
| women's club | +0.109 -> +0.029 | +0.100 -> +0.016 |
| women's international | +0.171 -> +0.072 | +0.188 -> +0.022 |
| men's club | -0.030 -> -0.012 | -0.025 -> +0.005 |
| men's international | +0.042 -> +0.038 | +0.038 -> +0.006 |

So the GBT's women's gaps are cut by about 60% (international) and 70% (club). The GBT + context row differs a little
from the production figures (Log-Loss 0.3670, ECE 0.0154) because of Spark's row-order sensitivity: compare variants
only within this table. NOT re-run: the step-5 opponent evaluation, the venue placebo and the GBT venue tests, and the
step-6b calibrator comparison.

**Calibration (figures in this paragraph are from BEFORE step 6b; see the step 6b bullet in the progress list for the current ones).** The raw GBT over-predicts the chasing team by ~4-6 points across the 45-85% range (predicted
0.55 vs actual 0.50) and did so in 9 of 10 held-out seasons: a systematic bias, not noise. It is now corrected by an
Isotonic calibrator (`ml/calibrate_win_probability.py`). Residuals on unseen seasons: mid-range gap about +/-0.5
points, but 70-90% still ~2 points optimistic and the 30-40% bucket ~2 points pessimistic. The raw column
`win_probability` and everything built on it (`wpa_by_ball`, the dashboard) are NOT yet switched to the calibrated one.
**Cause (found in step 6):** the over-optimism is concentrated in women's cricket (45-85% band: +16.7 points women's
international, +14.1 women's club, +3.8 men's international, -2.1 men's club) and women's cricket doubled its share of
rows (14% of training rows, 30% of held-out rows). The features do not say whether a match is men's or women's. One
global calibrator therefore fixes the average but cannot fix the segment gaps; adding `is_female` and `is_international`
to the model removes most of them (see step 6 findings).

**Model comparison** (`ml/compare_models.py`, table `model_comparison`). Identical held-out rows (1,201,560), same
preprocessing, hyperparameters fixed in advance and not tuned on the held-out seasons:

| Model | AUC | Brier | Log-Loss | ECE | Accuracy | Precision | Recall | F1 | Train |
|---|---|---|---|---|---|---|---|---|---|
| Gradient-Boosted Trees (maxIter 60, depth 5) | 0.9158 | 0.1183 | 0.3670 | 0.0154 | 0.8279 | 0.8219 | **0.8226** | 0.8223 | 79 s |
| Logistic Regression | **0.9172** | **0.1170** | **0.3629** | **0.0106** | **0.8289** | **0.8239** | 0.8224 | **0.8231** | 19 s |
| Random Forest (100 trees, depth 8) | 0.9083 | 0.1245 | 0.3921 | 0.0333 | 0.8212 | 0.8162 | 0.8137 | 0.8149 | 57 s |

(Figures above are the current ones, after the 2026-11-28 data fix. After step 6b but before the fix: GBT 0.9133 / 0.1201 / 0.3727 / ECE 0.0164, LR 0.9140 / 0.1192 / 0.3698 / 0.0093, RF 0.9054 / 0.1264 / 0.3974 / 0.0333. Before 6b: GBT 0.9109 / 0.1222 / 0.3780 / ECE 0.0198, LR 0.9115 / 0.1219 / 0.3758 / 0.0203, RF 0.9044 / 0.1270 / 0.3981 / 0.0317.)

Precision/recall/F1 are for "chasing team wins" at threshold 0.5. Findings to state honestly:
- **LR is marginally the best and GBT is essentially tied** (Log-Loss gap 0.004; LR wins 9 of 10 held-out seasons on
  Log-Loss). Do NOT describe GBT as "the best model". Random Forest is clearly worst and pulls probabilities toward 0.5.
- The 45-85% over-optimism appeared in **all three** models, so it is not a GBT quirk (since the data fix it is at most
  about 2.5 points in each model's own middle probability buckets). CORRECTED in step 6: it was first
  put down to "an era shift", but it is mostly a missing-context effect (no gender/level feature) combined with
  women's cricket doubling its share of rows. See the step 6 findings below.
- Likely reason trees add little: the engineered features (required rate, run-rate difference, resources left) already
  carry the nonlinearity. Consistent with Wickramasinghe (2022) finding that feature engineering drives performance.
- GBT stays the model of record only because scoring, calibration, WPA and the dashboard are already built on it.
- Caveat: nothing was tuned. A GBT tuned on a validation slice of late TRAINING seasons (never the test seasons)
  might overtake LR. If tuning is done, keep that protocol.

**Feature importance** (`ml/feature_importance.py`, table `feature_importance`). Built-in importances were cross-checked
with group-wise permutation importance on the held-out seasons (scramble a whole group of related features jointly;
stable to within 0.0012 across 2 repeats; unpermuted baselines reproduce the model comparison). Rise in Log-Loss when
the group is scrambled (current baselines: GBT 0.3670, LR 0.3629):

| Group | GBT | LR |
|---|---|---|
| Chase pressure (runs required, required rate, rate difference, runs per wicket needed) | +0.764 | +1.112 |
| Overs & wickets in hand (D/L-style: balls remaining, wickets down/remaining, resources left) | +0.016 | +0.100 |
| Player form (rolling striker/non-striker strike rate, striker average, bowler economy) | +0.018 | +0.018 |
| Who is playing (gender, level; added in 6b) | +0.017 | +0.025 |
| Scoreboard (current score, current run rate) | +0.007 | +0.029 |
| Match format | +0.003 | +0.003 |
| Recent momentum (runs/wickets in last 12 and 30 balls) | +0.002 | +0.002 |

(Player form fell in 6b from +0.030 to +0.019 for GBT: part of what "form" was telling the model was who is playing. The earlier figures in the next lines predate 6b.)

Findings:
- Chase pressure dominates every method and model; scrambling it drops AUC from 0.916 to about 0.54.
- Player form is a real but modest contributor (second for GBT; about +0.009 AUC).
- Recent momentum and match format add almost nothing once the state is known. The synopsis lists momentum as a headline
  feature; do not oversell it.
- Native shares agree on the top group but not in detail (RF gives player form under 1%, GBT about 10%); permutation
  supports the GBT. Logistic Regression signs are sensible (more runs per wicket needed or a higher required rate lowers
  the win probability; more wickets in hand, more balls left or a higher rolling strike rate raise it).
- Caveats: group permutation measures a group's UNIQUE contribution while the others stay intact, so a group whose
  information is duplicated elsewhere is understated. The D/L-style group is mostly redundant with chase pressure, so its
  small GBT number must NOT be read as "overs and wickets do not matter". Whether the richer state beats an
  overs-and-wickets-only state needs a retrain ablation (not done). This is global importance only: there is no
  per-prediction explanation.

The opponent and venue results below were measured BEFORE the 2026-11-28 data fix. Only the gender/level comparison
(baseline, + context, + venue and both) has been re-run since; its current figures are in the data-fix tables above.

**Opponent-performance features** (`features/opponent_features.py`, `ml/evaluate_opponent_features.py`; tables under
`/data/processed/features/opponent/{batter,bowler,team}`). Six features: striker and bowler record against this opposing
team (ratio to their own overall rate in the same format family, shrunk toward 1.0 when the record is thin, plus the
number of earlier balls) and the batting team's earlier head-to-head win rate and meeting count. Built from earlier
matches only; verified against an independent brute-force recomputation (0 mismatches in 400 sampled rows per table,
about 250-330 of them with real history). Retrained with and without them, same split, same untuned hyperparameters:

| Model | Variant | AUC | Brier | Log-Loss | Change in Log-Loss (95% match-level CI) |
|---|---|---|---|---|---|
| GBT | baseline | 0.9108 | 0.1223 | 0.3781 | |
| GBT | + opponent features | 0.9128 | 0.1210 | 0.3752 | -0.0029 [-0.0052, -0.0006], helped 9 of 10 seasons |
| Logistic Regression | baseline | 0.9115 | 0.1219 | 0.3757 | |
| Logistic Regression | + opponent features | **0.9145** | **0.1198** | **0.3702** | -0.0055 [-0.0075, -0.0035], helped 10 of 10 seasons |

- The gain is real but small (about 0.8-1.5% in Log-Loss, +0.002 to +0.003 AUC) and is **concentrated early in the chase**
  (first quarter: -0.008 GBT, -0.010 LR; last quarter about 0). That is what team/opponent information should do: it is a
  prior that matters before the match state has revealed much, and it fades as the state takes over. A label leak would
  not fade like that.
- Calibration is not improved (ECE 0.0208 -> 0.0210 GBT, 0.0203 -> 0.0207 LR): the over-optimism remains (its real
  cause, missing gender/level context, was found in step 6).
- Logistic Regression again beats GBT, and gains more from the new features.
- **Not tested:** which of the three features does the work (the team head-to-head rate is the likeliest, since the gain is
  early). A per-feature ablation would settle it.
- The production model does NOT use the opponent or venue features (it does use the step-6 context pair since 6b). Adopting
  more means another consolidated re-run (scoring, calibration, WPA, comparison, importance).
- Row-order noise: Spark's GBT moves by about 1e-4 in Log-Loss when the same rows arrive in a different order (e.g. after a
  join). The baseline reproduces step 3 exactly on the plain table (difference 0.0). Compare variants on the same frame.

**Venue par features and the gender/level control** (`features/venue_features.py`, `ml/evaluate_venue_features.py`,
`ml/evaluate_context_features.py`; tables `/data/processed/features/venue`, `venue_feature_evaluation`,
`venue_feature_comparisons`). Grounds are keyed on venue AND city ("County Ground" alone is six grounds). Features:
shrunk first-innings par run rate, venue chase win rate, depth of history, and target-vs-par. Built from earlier matches
only; 0 mismatches against a brute-force recomputation. Coverage: 91% of matches have at least one earlier match at the
ground, 68% have five or more.

Change in Log-Loss vs baseline (negative = better; 95% match-level intervals):

| Comparison | Logistic Regression | GBT |
|---|---|---|
| + venue features | -0.0092 [-0.0113, -0.0071], 10/10 seasons | -0.0021 [-0.0045, +0.0003], not distinguishable |
| + venue features, shuffled across matches (placebo) | -0.0005 (tiny, from the target-run-rate arithmetic) | **+0.0029, WORSE** |
| + `is_female`, `is_international` only | **-0.0060 [-0.0086, -0.0034], 10/10** | **-0.0056 [-0.0077, -0.0036], 9/10** |
| venue features ON TOP of gender/level | -0.0026 [-0.0037, -0.0015], 9/10 | not run |
| + opponent + venue vs + opponent | -0.0088 [-0.0109, -0.0067], 10/10 | -0.0024, not distinguishable |

Findings:
- **Two plain columns, `is_female` and `is_international`, are the single most valuable addition so far.** For Logistic
  Regression they halve calibration error (ECE 0.0203 -> 0.0093) and cut the raw 45-85% gap for women's international
  from +18.3 to +1.5 points. The GBT also gains (-0.0056) but its segment gaps only shrink (+17.0 -> +6.1).
- About two thirds of the LR "venue" gain is just this gender/level context (the format norm behind venue par is split
  by gender and team_type). The genuinely venue-specific part is about -0.0026 for LR.
- The placebo is not a harmless control for the GBT: random match-level features HURT it (+0.0029), because trees can
  memorise individual matches. For the GBT, judge a feature set against the baseline, not against the placebo.
- Logistic Regression with opponent + venue reaches Log-Loss 0.3612 (AUC 0.9185, Brier 0.1162) vs GBT 0.3721 on the
  same features, so the gap to the GBT widened. Untuned GBT hyperparameters (60 rounds, depth 5) may be the reason.
- Not tested: whether the step-5 opponent gain survives once gender/level is in the baseline (`team_h2h_matches` could
  partly proxy competition level); GBT with venue ON TOP of gender/level.
- Consequence for step 2: the isotonic calibrator is a band-aid for a missing feature. If gender/level goes into the
  model, the calibrator must be re-fitted afterwards, and may be much less necessary.

**Batter vs bowler matchup lookup** (`features/matchup_lookup.py`, `hive/10_create_matchup_lookup_table.hql`, table
`matchup_lookup`, 1,173,395 rows). A browsable lookup, NOT a model feature. Per (format family, batter, bowler) plus pooled
`ALL` rows: balls, runs, dismissals, dots, fours, sixes, strike rate, dot %, tier, an expected strike rate from the two
players' overall quality (batter rate x bowler rate / league rate, each excluding the pairing), a shrunk strike rate and
a z-score. Reconciles exactly with the source (5,842,127 balls, 5,897,590 runs, 234,344 dismissals); a sampled recompute
has 0 mismatches; 11 balls dropped where a same-name id collision made a player face himself.

How thin the data is (the reason it is a lookup):
- T20: 83% of 423,253 pairings are "thin" (under 12 balls) and hold half of all balls; only 2.8% of pairings have 30+ balls.
- ODI: 61% of 192,900 pairings are thin; 10% have 30+ balls.
- Even with 30+ balls, 21% of T20 pairings and 43% of ODI pairings have never produced a dismissal, so dismissal-based
  figures are unreliable for most pairings.

Is there matchup-specific signal? Among pairings with 30+ balls, z (observed vs two-player expectation) has variance
1.72 (T20) and 1.61 (ODI), and 12.7% / 11.5% fall beyond +/-2 against 4.6% expected by chance. So there is more spread
than noise produces, but this is an UPPER bound on a true matchup effect: it also absorbs phase of the innings, venue and
match-to-match form (balls within one meeting are correlated). For a pairing flagged |z| > 2, roughly 1 in 3 (4.6/12.7)
would be flagged by chance alone. Treat flags as prompts to look, not conclusions. Settling it needs an out-of-sample
test (does the earlier record predict later meetings beyond the expectation?), which has NOT been run.
- The table summarises the whole dataset "as of now"; using it to predict a match inside that period would leak.

## 5. Progress - done

- Docker/WSL2 working (needed Virtual Machine Platform enabled; firmware was fine). `~/.wslconfig`: 10 GB / 6 CPU / 4 GB swap.
- All 7 pipeline stages run end to end, every hop verified by row counts.
- Cluster is reproducible: `docker compose down` then `up -d --build` re-verified (stage 3 and model scoring rerun clean).
- Dashboard (step 9; five views when first built, 12 in commit `979bba4`, now the 5 modules described in the next bullet): bowler economy by phase (economy or dot-ball %), match explorer (win-probability curve, WPA per ball,
  five biggest swings), batter vs bowler (matchup lookup), model scorecard (comparison, reliability chart, permutation importance), what-if scorer.
  The what-if view scores via `docker exec spark-master` (host has Java 26, which Spark cannot run on); if that fails, the offline logistic regression scores the state and the page says why.
- README corrected to match what actually works.
- **Five-module dashboard** (Samaira's redesign, merged into `fix/rain-matches-etl` on 2026-11-28): live match centre
  (ICC Top 10 nations), player arena and duel, what-if and over simulator, engine and pipeline, model performance. Fixed
  during the merge: an unmeasured MapReduce-vs-Spark runtime benchmark ("8.4x speedup") was removed; the what-if
  headline is the offline model's own figure and is labelled as such (hand-set player factors are shown separately as an
  illustration, as are the duel and over simulations); the team and format filters now work from the plain snapshots (the
  `cricket_top10.db` / `top10_matches.tsv` files the code looks for are not in the repo and nothing here creates them).
  The dashboard no longer shows bowler economy, batting, venue/toss or phase views, has no gender or level selector, and
  does not call Spark; the API (`/api/predict`) does. Do not quote a runtime comparison: none has been measured.
- **Win Probability Added** (`ml/compute_wpa.py`, `hive/06_create_wpa_table.hql`): per-delivery P_t - P_{t-1} from the chasing
  team's view. Verified: row count equals the scored table, one null per chase, zero duplicate ball keys, per-chase WPA
  sums equal last-minus-first probability exactly. Run it after stage 6, and create the Hive table after the job.
- **Calibration correction** (`ml/calibrate_win_probability.py`, `hive/07_create_win_probability_calibrated_table.hql`).
  Fit on the first 5 held-out seasons, judged on the last 5 (never used for fitting). Cross-checked against an
  independent scikit-learn fit (identical to 4 decimals); the saved model reloads and reproduces every stored value exactly.
  Design notes: (a) fitting on training seasons would learn nothing because the GBT is already calibrated there;
  (b) isotonic is a step function whose ends hit exactly 0.0 and 1.0 (9 of 2,639 "0%" rows actually won), so outputs
  are clipped to [0.005, 0.995], which is metric-neutral (Log-Loss 0.3707 vs 0.3708); (c) the `split` column marks
  which rows are valid for judging: only `evaluation`. Do not quote calibration metrics from `train` or `calibration` rows.
- **Model comparison** (`ml/compare_models.py`, `hive/08_create_model_comparison_table.hql`): GBT vs Logistic
  Regression vs Random Forest on identical held-out rows. Retrained GBT reproduces the saved run (AUC difference
  4e-7) and its Brier/Log-Loss match the independent pandas figures. LR and RF models saved to HDFS.
- **Feature importance** (`ml/feature_importance.py`, `hive/09_create_feature_importance_table.hql`): native importances for
  GBT, Random Forest and Logistic Regression (standardised, signed coefficients) plus group-wise permutation importance for
  GBT and LR on the held-out seasons. 96 rows written and verified through Hive (107 after 6b added a group).
- **Opponent-performance features** built and evaluated (see section 4). Leakage-checked against a brute-force
  recomputation; the check also caught one duplicated (match, batter) key caused by two same-name players on opposite
  sides, which is now excluded. Result: a small, real improvement concentrated early in the chase. Not adopted into the
  production model yet.
- **Venue par features** built, leakage-checked, and evaluated with a placebo and a gender/level control (see section 4).
  The control found that the model lacks gender/level context, which explains most of the calibration problem and most
  of the "venue" gain. The earlier "era shift" explanation of the over-optimism was wrong and has been corrected.
- **Batter vs bowler matchup lookup** built and reconciled (see section 4): 1,168,224 rows when built (1,173,395 since the data fix) with sample-size tiers, a
  two-player expected strike rate and z-scores, queryable through Hive. Shown in the dashboard's batter-vs-bowler view.
- **Dot-ball percentage in the MapReduce job** (`mapper.py`, `reducer.py`, `hive/04`). Two columns appended to the end of the
  output (`dot_balls`, `dot_ball_pct`), so no earlier column moved. Proof: the original nine columns are byte-for-byte
  identical to the pre-change output (matching checksums, backup was kept in `/data/mapreduce_backup/economy_before_dots`),
  and `mapreduce/verify_with_spark.py` recomputes all rows (33,107 at the time) in Spark from the deliveries Parquet with zero mismatches on
  runs, balls, wickets, dots and every derived column. League-wide dot-ball rates (dot %): ODI powerplay 68.1, middle 54.0,
  death 40.7; T20 powerplay 50.8, middle 37.2, death 34.0. Two bowler-phase rows have no legal balls, so their percentage is
  blank. Also fixed an inconsistency from the matchup step: `matchup_lookup.dot_pct` was a fraction and is now a percentage.
- **Context features adopted (step 6b)** (`ml/train_win_probability.py`: `CONTEXT_FEATURES`, derived in `prepare()` from the
  training table's `gender` and `team_type`, which have no nulls; `ml/verify_context_adoption.py`). Backup of every output
  taken first in HDFS `/data/backup_pre6b` (identical file counts and bytes). Re-run in order: train, score, compare_models,
  feature_importance, calibrate, compute_wpa, Hive tables, dashboard snapshots. Results on the same 1,201,560 held-out rows:
  Log-Loss 0.3780 -> 0.3727 (paired change -0.00533, match-level 95% interval [-0.00729, -0.00336], 9 of 10 seasons better,
  2024 slightly worse), Brier 0.1222 -> 0.1201, ECE 0.0198 -> 0.0164, AUC 0.9109 -> 0.9133. Raw 45-85% calibration gap by
  segment (predicted - actual), before -> after: women's club +0.141 -> +0.052, women's international +0.167 -> +0.067,
  men's club -0.021 -> -0.003, men's international +0.038 -> +0.037 (unchanged). So the gap is cut by about 60% for women
  but not gone, and men's international is untouched. Calibrator: still helps (Log-Loss 0.3718 -> 0.3682) but less, and its
  evaluation-season ECE (0.0108) is slightly worse than before 6b (0.0069). The scored and calibrated tables cover exactly
  the same 2,565,140 rows as before with the same split labels. Dashboard what-if view now has gender and level selectors
  (same chase state: 0.346 men's international, 0.234 women's international; since the 2026-11-28 data fix and retrain, 0.388 and 0.291). The step 5 and 6 evaluation scripts still use
  their own pre-6b recipe, so their "baseline" means the pre-6b model.
- **Dashboard extension (step 9)** (`dashboard/app.py`, `data_access.py`, `export_snapshots.sh`). New snapshots: `model_comparison`,
  `feature_importance`, `calibration_buckets` (reliability table aggregated in Hive on the `evaluation` split), `wpa_by_ball`
  (slim: match_id, ball_seq, prev prob, wpa; 2,547,429 rows) and `matchup_lookup` (balls >= 12 only: 292,866 of 1,173,395 rows).
  Every snapshot row count was checked against Hive. All views run without exceptions under Streamlit AppTest and were looked
  at in a browser. Only the CSV path was exercised: PyHive is not installed on this host, so the Hive-side SQL added to
  `data_access.py` is written but untested. Findings: (a) the economy ranking is dominated by strong-side bowlers against weak
  associate sides (e.g. T20 powerplay economy 3.6 with 68% dots; checked against raw deliveries, real data, not a pipeline
  bug) so that view carried a warning (the current dashboard has no bowler ranking); (b) Altair `sort="x"` on a layered chart did not order the bars, so the order is now explicit.
  The calibrated probability is shown only as an aggregate reliability chart, not per match (would need another ~100 MB snapshot).
- **Full project report** (`docs/PROJECT_REPORT.md`; a Word copy and a viva cheat sheet exist locally in `docs/` but are gitignored): evidence-based 14-chapter report, status table, testing report, demo script, slide outline, 25 viva Q&A, readiness assessment and the list of information still needed from the team. Numbers in it are the post-6b ones.
- Documents produced (outside the repo): synopsis, literature survey table, project charter (docx + published artifact).

- **Data fix and re-run (2026-11-28)**: the three faults in section 4. Backup first: HDFS `/data/backup_pre_overs_fix`
  (file counts and bytes matched) and local `D:\bda\backups\pre_overs_fix`. Verified: every match outside the 158 has
  identical delivery rows apart from the new `wicket_kinds` column; `matches` and `player_registry` unchanged; MapReduce
  agrees with the Spark recomputation on all 33,180 rows and with `dashboard/generate_analytical_cache.py` (raw files, all
  matches, runs, balls, wickets, dots) with 0 mismatches; the training table has the same keys, labels and split sizes, and
  `balls_remaining` changed only in five-ball-over matches. Not re-run: opponent, venue and context evaluations. The
  notebook's code cells were updated and run up to the match-state cell, but its saved outputs are from before the fix.

### Bugs found and fixed (read before debugging similar symptoms)

1. `hadoop.env` had no `yarn.nodemanager.aux-services` -> no MapReduce job could run.
2. NodeManager memory 4096 MB < AM + reduce container -> job would hang forever at reduce. Now 8192.
3. `run_job.sh`: `-files` placed after `-partitioner`; generic options must precede streaming options.
4. `run_job.sh`: needs `-cmdenv PYTHONPATH=.` - symlinked task files break `import phase_utils` (fails only under YARN).
5. `hive/run_all.sh` had a literal `\n` -> loop hit a bogus filename and stage 05 never ran.
6. `MSCK REPAIR` ordering: Hive runs before ML writes, so `win_probability_by_ball` showed 0 rows silently. Repair after stage 6.
7. beeline `csv2` wraps comma-containing values in NUL bytes (corrupted 56% of `matches` rows). Exports are TSV now.
8. Momentum features were never imputed, so the what-if scorer failed on nulls. Now in the `Imputer` (metrics unchanged).
9. `target.overs` typed as an integer: Spark silently dropped the innings of every match with a value like 43.4. Found only
   by reconciling the MapReduce output against the raw files, so keep that check.
10. `balls_remaining` used `overs * 6`, wrong for The Hundred. It also inflated the apparent women's calibration gap.

## 6. What is left (prioritised)

Status key: cheap = hours, medium = a day or two, risky = needs new software or has data-quality limits.

| # | Item | Effort | Notes |
|---|---|---|---|
| 1 | ~~Win Probability Added (WPA)~~ **DONE** | done | `ml/compute_wpa.py` + `wpa_by_ball` table. Shown in the dashboard's match explorer. |
| 2 | ~~Calibration correction~~ **DONE** | done | Isotonic, fit/judged on a time split of the held-out seasons. Open follow-up: decide whether WPA and the dashboard should use the calibrated column (isotonic gives only ~715 distinct values, so calibrated WPA has flat stretches of exactly 0). |
| 3 | ~~Model comparison (LR + RF)~~ **DONE** | done | See section 4. Open follow-ups: SVM / Decision Tree / Voting (Chakraborty et al. list) are not built; optional validated tuning of GBT. |
| 4 | ~~Feature importance~~ **DONE** | done | Native + group permutation; see section 4. Optional follow-up: a retrain ablation (overs, wickets, runs required only vs the full feature set) to test whether the richer state beats a D/L-style state. |
| 5 | ~~Opponent-performance features~~ **DONE (evaluated, not adopted)** | done | Small real gain; see section 4. Open: which of the three features does the work, and whether to adopt them in a single consolidated re-run at the end. |
| 6 | ~~Venue par baselines~~ **DONE (evaluated, not adopted)** | done | Small venue-specific gain beyond gender/level; see section 4. The bigger discovery is the missing gender/level context. |
| 6b | ~~Add `is_female`, `is_international` to the model~~ **DONE** | done | Done and verified (progress list, step 6b): Log-Loss -0.0053 with a match-level interval excluding zero; women's calibration gap cut ~60% but not removed. Open: men's international gap unchanged; opponent/venue features still not adopted. |
| 7 | ~~Batter-bowler matchup lookup~~ **DONE** | done | `matchup_lookup` table with reliability tiers; see section 4. Open: an out-of-sample test of whether earlier head-to-head predicts later meetings Dashboard view done. Still NOT a model feature. |
| 8 | ~~Dot-ball % in the MapReduce job~~ **DONE** | done | `dot_balls`, `dot_ball_pct` appended to the output and the Hive table; verified (section 4). Shown in the dashboard's economy view. |
| 9 | ~~Dashboard extension~~ **DONE** | done | 5 modules. Open: Hive-path SQL untested; no gender/level selector or production-model scoring in the what-if module; the economy ranking is no longer shown. |
| 10 | XGBoost / LightGBM | risky | Not in MLlib. Needs xgboost4j-spark or SynapseML on Spark 3.1.1 (JAR compatibility risk). |
| 11 | LSTM | risky | Not in MLlib; needs TensorFlow/PyTorch, per-match sequence data, CPU-only. Treat as optional. |
| 12 | TreeSHAP | risky | Depends on #10. Global feature importance (#4) is delivered; only the per-prediction explanation is still absent. |

Agreed fallback if time runs short: the three-model comparison stands as delivered; XGBoost/LightGBM and LSTM are
stretch goals, not requirements. (GBT is the model of record for pipeline continuity, not because it won.)

### Housekeeping and open decisions

- **Git (as of 2026-11-28):** the data fix is committed on branch `fix/rain-matches-etl` (from `c391363`), which also
  takes in `origin/main` up to `4b8b02d`; it is not yet merged into `main`. Local `*.bak*` and `verify_*.txt` files remain;
  Git ignores them.
- Delta Lake (listed in an earlier plan) adds little here: the data is immutable after load. Recommend dropping it.
- The synopsis does not mention the dashboard, but it is built and working; decide whether to describe it.
- Team matrix names are still "to be assigned".
- Decide whether to adopt gender/level (and the opponent and venue features) into the production model in ONE
  consolidated re-run, then re-fit the calibrator. Steps 5 and 6 evaluated features without changing production.
- Wherever the over-optimism is explained (report, viva), use the corrected cause (missing gender/level context plus
  women's cricket doubling its share), not "era shift".
- The published artifact (https://claude.ai/artifact/28DaSSvnKqR41Sa3vVNKKx, version 3) and the first Word charter
  (`BallbyBallCharter_updated.docx`, in Downloads; the original is untouched) were refreshed with held-out figures (AUC 0.913,
  Brier 0.120, Log-Loss 0.373), current component statuses and the corrected explanation. `BallbyBallCharterPlain.docx` is a
  forward-looking plan with no progress claims and was left as is.

## 7. Design invariants - do not break these

- **No leakage.** Train/test split is by date, never random. Rolling player form uses
  `rowsBetween(-10, -1)` so the current match never contributes to its own average.
- **Verify by row count, not exit code.** Several failures here exited 0 (0 rows, empty tables, header-only exports).
- **`match_id` is a string** (the filename stem; `wi_201706` must not collide with `201706`). Never cast it to int.
- Joins key on `(match_id, player_name)`: Cricsheet has no global player file, only per-match registries.
- Phase/model work covers **limited-overs only** (ODI/ODM/T20/IT20). Tests are stored and queryable but excluded.
- Phase boundaries (0-indexed overs): T20/IT20 0-5 / 6-14 / 15+; ODI/ODM 0-9 / 10-39 / 40+. Rain-shortened matches keep
  full-length boundaries (documented approximation).
- Cricsheet `target.overs` is OVERS.BALLS notation (43.4 = 43 overs and 4 balls) and must be read as a decimal type.
  Balls available = whole overs x `balls_per_over` + the digit (`innings_balls_cap`). An over is 5 balls in The Hundred
  (`match_type` T20, `balls_per_over` 5), so never write `overs * 6`.
- A fractional `target.overs` means rain stopped the chase there: `target_runs` is then the par score at that ball plus one,
  fixed after the fact. Those chases (`target_set_at_stoppage`) stay in every table but are kept OUT of the
  win-probability training and scored tables, because the target and end point would leak the future.
- A bowler's wicket is bowled, caught, lbw, stumped, caught and bowled or hit wicket (from `wicket_kinds`, every dismissal
  on the ball). Run-outs and retirements are not credited.
- Bowler economy excludes byes/legbyes, charges wides/no-balls, and wides/no-balls are not legal balls.
- A bowler's dot ball is a LEGAL ball on which he is charged no runs (so a bye ball IS a dot; some sources disagree).
  `matchup_lookup.dot_pct` is the batter's view (balls faced with no runs at all) and differs by design. Both are
  percentages on a 0-100 scale; never mix a fraction and a percentage in one project.
- Team names are not unique: "India" men and "India" women share a name. Any team-level history must be split by
  `gender` and `team_type`. Player ids can also collide when two same-name players are on opposite sides of one match.
- Any history feature must be verified against a brute-force recomputation (a self-join on strictly earlier matches,
  no windows), not just assumed correct because the window ends at row -1.

## 8. Environment quirks (Windows host)

- Git Bash rewrites `/workspace/...` into `C:/Program Files/Git/workspace/...`. Always `export MSYS_NO_PATHCONV=1`.
- Container images are old: `spark-submit` is at `/spark/bin/spark-submit` (not on PATH); the Spark image has no
  `core-site.xml` (pass `fs.defaultFS`); namenode has `hdfs` but only Python 3.5; spark-master has Python 3.7 but no `hdfs`.
  That is why stage 1 is split across two containers.
- Host Java is 26, which Spark cannot run on. PyHive's `sasl` needs MSVC to build, so the dashboard uses TSV snapshots
  and says so in its sidebar.
- Bind-mounting the project into containers makes small-file work slow (stage 1 upload ~42 min).
- Host has no Node, pandoc or LibreOffice. Word files are built with `python-docx` in `venv`. Keep generator scripts
  pure ASCII (use `\uXXXX` escapes) and never print non-cp1252 characters to the console.
- `docker compose` no longer needs the `version:` key (removed).
- Measured run times (2026-11-28, raw data already in HDFS): ETL 3 min, MapReduce 80 s, features and matchups 4 min,
  training to feature importance 16 min (importance alone 8 min), snapshot export 2 min. Copying `/data/processed`
  (5,700 small files) with `hdfs dfs -cp` took about 30 min.
- Spark is **3.1.1**: functions added later (`min_by`/`max_by` are 3.3+) do not exist. Use struct min/max instead.
- `beeline -f` with `MSCK REPAIR` prints a long run of `null` lines. Harmless; filter it when scripting.
- `F.col(...)` cannot be built at import time (no Spark session yet). Wrap such expressions in functions.
- When patching files from a shell heredoc, backslashes in the patch text get altered (a `\t` arrives as a real tab).
  Build them with `chr(92)` and verify the patched file by printing it. Some repo files have CRLF endings
  (`mapper.py`, `phase_utils.py`, most of `ml/`): patch them with a script that preserves CRLF, not a whole-file rewrite.
- Docker Desktop has been found stopped at the start of several sessions, so check `docker info` first and launch
  `%LOCALAPPDATA%\Programs\DockerDesktop\Docker Desktop.exe` if needed. Containers restart on their own afterwards.

## 9. Context for the evaluation

Graded on: Problem Definition 10%, Objectives and Outcomes 10%, Methodology 10%, Literature Survey 20%,
Progress 10%, Individual Understanding 20%, Continuity 20%. Honest framing matters more than breadth: the
synopsis promises multi-model comparison, calibration, and explanation, which items 1-4 above deliver cheaply.
Chakwate & Madhan (LSTM) and Chakraborty et al. (6-algorithm comparison) are cited gaps. Three models are now
compared (GBT, Logistic Regression, Random Forest); SVM, Decision Tree, XGBoost and a Voting ensemble are not built and
there is no LSTM, so do not claim parity with those papers' full technique lists until items 10 and 11 exist.
