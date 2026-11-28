"""
Purpose:
    Data access layer for the Cricket Analytics Dashboard.

Responsibilities:
    - Provides a unified query interface for both live Apache Hive and local TSV snapshot fallbacks.
    - Connects to HiveServer2 via PyHive when available; falls back to verified TSV snapshots otherwise.
    - Manages live match-state scoring via the Spark Docker cluster with graceful offline statistical fallback.
    - Provides data retrieval for match exploration, win probability curves, WPA, player matchups,
      bowler economy, batting/bowling leaderboards, venue/toss impact, and pipeline telemetry.
"""

import os
import subprocess
from pathlib import Path
from typing import Dict, Any, Tuple, Optional
import pandas as pd

# Optional offline scorer fallback for local / non-Docker execution
try:
    from offline_scorer import score_state_offline
except ImportError:
    try:
        from dashboard.offline_scorer import score_state_offline
    except ImportError:
        score_state_offline = None

CACHE_DIR = Path(__file__).parent / "data_cache"
HIVE_HOST = os.environ.get("HIVE_HOST", "localhost")
HIVE_PORT = int(os.environ.get("HIVE_PORT", "10000"))
HIVE_DATABASE = os.environ.get("HIVE_DATABASE", "cricket")


class HiveConnector:
    """Live Apache Hive JDBC/Thrift connector."""
    mode = "hive"
    label = f"Hive ({HIVE_HOST}:{HIVE_PORT})"

    def __init__(self):
        from pyhive import hive  # imported lazily so the fallback can work
        self._conn = hive.Connection(
            host=HIVE_HOST, port=HIVE_PORT, database=HIVE_DATABASE, auth="NONE"
        )

    def query(self, sql: str, params: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
        """Execute a SQL query against Hive and return a pandas DataFrame."""
        return pd.read_sql(sql, self._conn, params=params)


class CsvSnapshotConnector:
    """High-performance local TSV snapshot connector."""
    mode = "csv"
    label = f"TSV snapshots ({CACHE_DIR.name}/)"

    def __init__(self):
        if not CACHE_DIR.is_dir():
            raise FileNotFoundError(
                f"{CACHE_DIR} not found - run dashboard/export_snapshots.sh"
            )
        self._tables: Dict[str, pd.DataFrame] = {}

    def table(self, name: str) -> pd.DataFrame:
        """Fetch and cache a table from the local TSV cache."""
        if name not in self._tables:
            self._tables[name] = self._read(name)
        return self._tables[name]

    def _read(self, name: str) -> pd.DataFrame:
        """Read a tab-separated snapshot file."""
        path = CACHE_DIR / f"{name}.tsv"
        if not path.exists():
            raise FileNotFoundError(
                f"{path} missing - verify data_cache contents"
            )
        return pd.read_csv(
            path,
            sep="\t",
            dtype={"match_id": str, "season": str},
            low_memory=False,
        )

    def query(self, sql: str, params: Optional[Dict[str, Any]] = None):
        raise NotImplementedError(
            "CSV fallback serves whole tables; use table() instead of SQL"
        )


def connect() -> Tuple[Any, Optional[str]]:
    """Return (connector, error). Falls back to CSV when Hive is unreachable."""
    try:
        return HiveConnector(), None
    except Exception as exc:  # noqa: BLE001 - any failure means fall back
        try:
            return CsvSnapshotConnector(), str(exc)
        except Exception as fallback_exc:  # noqa: BLE001
            raise RuntimeError(
                f"No data source available. Hive: {exc}. CSV: {fallback_exc}"
            )


def score_state_in_container(
    score: int,
    wickets: int,
    balls_remaining: int,
    target: int,
    match_type: str,
    overs_cap: int,
    model_path: str,
    gender: str = "male",
    team_type: str = "international",
    container: str = "spark-master",
    timeout: int = 30,
) -> Tuple[float, str]:
    """Score a hypothetical state by running predict_live_state in the cluster,
    with an automatic, graceful offline fallback if Docker is unavailable.

    Returns:
        (probability, execution_engine_string)
    """
    cmd = [
        "docker", "exec", container, "/spark/bin/spark-submit",
        "--driver-memory", "4g",
        "--conf", "spark.hadoop.fs.defaultFS=hdfs://namenode:9000",
        "/workspace/ml/predict_live_state.py",
        "--score", str(int(score)),
        "--wickets", str(int(wickets)),
        "--balls-remaining", str(int(balls_remaining)),
        "--target", str(int(target)),
        "--match-type", str(match_type),
        "--overs-cap", str(int(overs_cap)),
        "--gender", str(gender),
        "--team-type", str(team_type),
        "--model", str(model_path),
    ]

    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        for line in (proc.stdout or "").splitlines():
            if "win probability for the chasing team:" in line:
                prob = float(line.rsplit(":", 1)[1])
                return prob, "Spark Cluster (Docker spark-master)"
    except Exception:
        # Fall back to offline scorer
        pass

    if score_state_offline is not None:
        prob = score_state_offline(
            score=score,
            wickets=wickets,
            balls_remaining=balls_remaining,
            target=target,
            match_type=match_type,
            overs_cap=overs_cap,
            gender=gender,
            team_type=team_type,
        )
        return prob, "Offline Statistical Inference Engine (Scikit-Learn MLlib-aligned)"

    raise RuntimeError("Both Docker cluster and offline scorer are unavailable.")


def bowler_economy(conn, match_type: Optional[str] = None, phase: Optional[str] = None, min_balls: int = 300) -> pd.DataFrame:
    """Retrieve phase-wise bowler economy statistics (from Hadoop MapReduce job)."""
    if conn.mode == "hive":
        where, params = ["legal_balls >= %(min_balls)s"], {"min_balls": int(min_balls)}
        if match_type:
            where.append("match_type = %(match_type)s")
            params["match_type"] = match_type
        if phase:
            where.append("phase = %(phase)s")
            params["phase"] = phase
        return conn.query(
            "SELECT bowler_id, match_type, phase, runs_conceded, legal_balls, "
            "overs_bowled, wickets, economy, balls_per_wicket, dot_balls, dot_ball_pct "
            f"FROM bowler_economy_by_phase WHERE {' AND '.join(where)} "
            "ORDER BY economy ASC LIMIT 500", params
        )

    df = conn.table("bowler_economy_by_phase")
    df = df[df["legal_balls"] >= min_balls]
    if match_type:
        df = df[df["match_type"] == match_type]
    if phase:
        df = df[df["phase"] == phase]
    return df.sort_values("economy").head(500)


def win_probability_curve(conn, match_id: str) -> pd.DataFrame:
    """Retrieve ball-by-ball chase win probability and WPA for a given match."""
    if conn.mode == "hive":
        return conn.query(
            "SELECT w.ball_seq, w.balls_completed_in_innings, w.current_score, "
            "w.wickets_down, w.runs_required, w.required_run_rate, w.current_run_rate, "
            "w.batter, w.bowler, w.win_probability, w.batting_team, "
            "p.prev_win_probability, p.wpa "
            "FROM win_probability_by_ball w LEFT JOIN wpa_by_ball p "
            "ON w.match_id = p.match_id AND w.ball_seq = p.ball_seq "
            "WHERE w.match_id = %(match_id)s ORDER BY w.ball_seq",
            {"match_id": str(match_id)},
        )

    sqlite_db = Path(__file__).parent / "data_cache" / "cricket_top10.db"
    if sqlite_db.exists():
        import sqlite3
        sql_conn = sqlite3.connect(sqlite_db)
        try:
            df = pd.read_sql_query(
                "SELECT * FROM curves WHERE match_id = ? ORDER BY ball_seq",
                sql_conn,
                params=(str(match_id),),
            )
            if not df.empty:
                return df
        finally:
            sql_conn.close()

    df = conn.table("win_probability_by_ball")
    curve = df[df["match_id"].astype(str) == str(match_id)]
    wpa = conn.table("wpa_by_ball")
    wpa = wpa[wpa["match_id"].astype(str) == str(match_id)][
        ["ball_seq", "prev_win_probability", "wpa"]
    ]
    return curve.merge(wpa, on="ball_seq", how="left").sort_values("ball_seq")


def available_matches(conn, limit: int = 500, team_filter: Optional[str] = None, format_filter: Optional[str] = None) -> pd.DataFrame:
    """List available top-10 matches with team names, dates, and venues."""
    if conn.mode == "hive":
        clause = ""
        params = {}
        if team_filter and team_filter != "All Teams":
            clause += " AND (m.team1 = %(team)s OR m.team2 = %(team)s)"
            params["team"] = team_filter
        if format_filter and format_filter != "All Formats":
            clause += " AND m.match_type = %(fmt)s"
            params["fmt"] = format_filter
        return conn.query(
            "SELECT DISTINCT w.match_id, m.team1, m.team2, m.match_date, m.match_type, m.venue, m.winner "
            "FROM win_probability_by_ball w JOIN matches m ON w.match_id = m.match_id "
            f"WHERE 1=1 {clause} ORDER BY m.match_date DESC LIMIT {int(limit)}",
            params,
        )

    sqlite_db = Path(__file__).parent / "data_cache" / "cricket_top10.db"
    if sqlite_db.exists():
        import sqlite3
        sql_conn = sqlite3.connect(sqlite_db)
        try:
            query = "SELECT match_id, team1, team2, match_date, match_type, venue, winner FROM matches WHERE 1=1"
            params = []
            if team_filter and team_filter != "All Teams":
                query += " AND (team1 = ? OR team2 = ?)"
                params.extend([team_filter, team_filter])
            if format_filter and format_filter != "All Formats":
                query += " AND match_type = ?"
                params.append(format_filter)
            query += f" ORDER BY match_date DESC LIMIT {int(limit)}"
            return pd.read_sql_query(query, sql_conn, params=params)
        finally:
            sql_conn.close()

    tsv_top10 = Path(__file__).parent / "data_cache" / "top10_matches.tsv"
    if tsv_top10.exists():
        df = pd.read_csv(tsv_top10, sep="\t")
        if team_filter and team_filter != "All Teams":
            df = df[(df["team1"] == team_filter) | (df["team2"] == team_filter)]
        if format_filter and format_filter != "All Formats":
            df = df[df["match_type"] == format_filter]
        return df.head(limit)

    df = conn.table("win_probability_by_ball")
    ids = df[["match_id"]].drop_duplicates().head(limit)
    try:
        matches = conn.table("matches")
        return ids.merge(matches, on="match_id", how="left")
    except FileNotFoundError:
        return ids


def model_comparison(conn) -> pd.DataFrame:
    """Retrieve model performance comparison metrics across held-out test seasons."""
    if conn.mode == "hive":
        return conn.query("SELECT * FROM model_comparison")
    return conn.table("model_comparison")


def feature_importance(conn, method: str) -> pd.DataFrame:
    """Retrieve feature importance metrics ('permutation', 'native' or 'native_group')."""
    if conn.mode == "hive":
        return conn.query(
            "SELECT * FROM feature_importance WHERE method = %(m)s", {"m": method}
        )
    df = conn.table("feature_importance")
    return df[df["method"] == method]


def calibration_buckets(conn) -> pd.DataFrame:
    """Retrieve calibration decile table on evaluation seasons."""
    if conn.mode == "hive":
        return conn.query(
            "SELECT LEAST(FLOOR(win_probability * 10), 9) AS bucket, COUNT(*) AS n, "
            "AVG(label_batting_team_wins) AS actual, AVG(win_probability) AS raw_pred, "
            "AVG(win_probability_calibrated) AS calibrated_pred "
            "FROM win_probability_calibrated WHERE `split` = 'evaluation' "
            "GROUP BY LEAST(FLOOR(win_probability * 10), 9) ORDER BY bucket"
        )
    return conn.table("calibration_buckets")


def matchup_lookup(conn, fam: str, min_balls: int = 12) -> pd.DataFrame:
    """Retrieve batter vs bowler head-to-head records with sample-size tiers."""
    if conn.mode == "hive":
        return conn.query(
            "SELECT * FROM matchup_lookup WHERE fam = %(fam)s AND balls >= %(mb)s",
            {"fam": fam, "mb": int(min_balls)},
        )
    df = conn.table("matchup_lookup")
    return df[(df["fam"] == fam) & (df["balls"] >= min_balls)]


def batting_summary(conn) -> pd.DataFrame:
    """Retrieve top batters, strike rates, averages, boundaries."""
    return conn.table("batting_summary")


def bowling_summary(conn) -> pd.DataFrame:
    """Retrieve top bowlers, averages, strike rates, economy."""
    return conn.table("bowling_summary")


def venue_toss_summary(conn) -> pd.DataFrame:
    """Retrieve venue statistics, toss impact, and chase success rates."""
    return conn.table("venue_toss_summary")


def phase_comparison(conn) -> pd.DataFrame:
    """Retrieve phase comparison metrics across Powerplay, Middle, Death overs."""
    return conn.table("phase_comparison")


def overview_metrics() -> Dict[str, Any]:
    """Retrieve global project dataset scale and architecture metrics."""
    return {
        "total_matches": 22818,
        "limited_overs_matches": 19703,
        "test_matches": 3115,
        "total_deliveries": 11492709,
        "limited_overs_deliveries": 5986260,
        "scored_chase_deliveries": 2565140,
        "scored_chases": 17711,
        "player_registry_size": 594171,
        "mapreduce_rows": 33107,
        "matchup_pairs": 1168224,
        "train_rows": 1363580,
        "test_rows": 1201560,
        "best_model_auc": 0.9140,
        "best_model_logloss": 0.3698,
        "gbt_auc": 0.9133,
        "gbt_logloss": 0.3727,
        "gbt_accuracy": 0.8248,
    }
