"""DuckDB/MotherDuck connection management, GitHub live sync, and cached queries."""

import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any, Optional
import urllib.request

import duckdb
import pandas as pd
import streamlit as st

DEFAULT_GITHUB_REPO = "Brahamim42/ifl-moneyball"
DEFAULT_GITHUB_BRANCH = "main"
GITHUB_DB_REL_PATH = "data/silver/scout_warehouse.duckdb"
GITHUB_LOGS_REL_PATH = "data/bronze/etl_run_logs.parquet"
GITHUB_HEALTH_REL_PATH = "data/silver/dbt_health_summary.json"
LIVE_CACHE_DIR = Path(tempfile.gettempdir()) / "il_scout_engine_live"

LOCAL_DB_CANDIDATES = [
    Path("data/silver/scout_warehouse.duckdb"),
    Path("../data/silver/scout_warehouse.duckdb"),
    Path("data/warehouse.duckdb"),
]


def _get_setting(key: str, default: Optional[str] = None) -> Optional[str]:
    """Read a configuration value from environment variables or Streamlit secrets."""
    val = os.environ.get(key)
    if val:
        return val
    if hasattr(st, "secrets"):
        try:
            sec = st.secrets.get(key)
            if sec:
                return str(sec)
        except Exception:
            pass
    return default


def _is_cloud_runtime() -> bool:
    """Detect Streamlit Community Cloud runtime so local dev prefers local DuckDB."""
    cwd_str = str(Path.cwd()).replace("\\", "/")
    if "/mount/src" in cwd_str:
        return True
    if os.environ.get("STREAMLIT_SHARING_MODE"):
        return True
    return False


def _find_local_db() -> Optional[Path]:
    configured = _get_setting("DUCKDB_PATH")
    if configured:
        cfg_path = Path(configured)
        if cfg_path.exists():
            return cfg_path
    for p in LOCAL_DB_CANDIDATES:
        if p.exists():
            return p
    return None


def _download_file_atomic(url: str, dest: Path, headers: dict[str, str], timeout: int = 30) -> bool:
    """Download a remote file atomically to dest using stdlib urllib."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest.with_name(f"{dest.name}.{os.getpid()}.tmp")
    try:
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=timeout) as resp, open(tmp_path, "wb") as out:
            while True:
                chunk = resp.read(262144)
                if not chunk:
                    break
                out.write(chunk)
        if tmp_path.stat().st_size == 0:
            tmp_path.unlink(missing_ok=True)
            return False
        os.replace(tmp_path, dest)
        return True
    except Exception:
        tmp_path.unlink(missing_ok=True)
        return False


def _cleanup_old_cached_files(cache_dir: Path, prefix: str, suffix: str, keep: Path) -> None:
    """Best-effort cleanup of older versioned cache files."""
    try:
        for existing in cache_dir.glob(f"{prefix}*{suffix}"):
            if existing != keep:
                try:
                    existing.unlink()
                except OSError:
                    pass
    except Exception:
        pass


@st.cache_data(ttl=60, show_spinner=False)
def sync_live_github_artifacts() -> dict[str, Any]:
    """Fetch latest DuckDB warehouse, ETL logs, and dbt health JSON from GitHub main."""
    enabled = (_get_setting("GITHUB_DATA_SYNC", "true") or "true").strip().lower()
    if enabled in ("false", "0", "no", "off"):
        return {}

    repo = _get_setting("GITHUB_DATA_REPO", DEFAULT_GITHUB_REPO) or DEFAULT_GITHUB_REPO
    branch = _get_setting("GITHUB_DATA_BRANCH", DEFAULT_GITHUB_BRANCH) or DEFAULT_GITHUB_BRANCH
    gh_token = _get_setting("GITHUB_TOKEN")

    base_headers: dict[str, str] = {"User-Agent": "il-scout-engine-dashboard"}
    if gh_token:
        base_headers["Authorization"] = f"Bearer {gh_token}"

    ref = branch
    version = ""
    label = f"GitHub Live ({branch})"

    # Tier 1: Exact latest commit SHA from GitHub API (zero CDN delay)
    try:
        api_url = f"https://api.github.com/repos/{repo}/commits/{branch}"
        api_headers = {**base_headers, "Accept": "application/vnd.github.sha"}
        req = urllib.request.Request(api_url, headers=api_headers)
        with urllib.request.urlopen(req, timeout=4) as resp:
            sha = resp.read().decode("utf-8").strip()
            if re.fullmatch(r"[0-9a-fA-F]{40}", sha):
                ref = sha
                version = sha[:12].lower()
                label = f"GitHub Live ({branch} @ {sha[:7].lower()})"
    except Exception:
        pass

    # Tier 2: Zero-rate-limit raw.githubusercontent.com HEAD ETag fallback
    if not version:
        try:
            head_url = f"https://raw.githubusercontent.com/{repo}/{branch}/{GITHUB_DB_REL_PATH}"
            head_headers = {**base_headers, "Cache-Control": "no-cache"}
            req = urllib.request.Request(head_url, headers=head_headers, method="HEAD")
            with urllib.request.urlopen(req, timeout=5) as resp:
                raw_etag = resp.headers.get("ETag") or resp.headers.get("Content-Length") or ""
                clean_etag = re.sub(r"[^A-Za-z0-9]", "", raw_etag)
                if clean_etag:
                    version = clean_etag[:16].lower()
        except Exception:
            return {}

    if not version:
        return {}

    db_file = LIVE_CACHE_DIR / f"scout_warehouse_{version}.duckdb"
    if not db_file.exists() or db_file.stat().st_size == 0:
        db_url = f"https://raw.githubusercontent.com/{repo}/{ref}/{GITHUB_DB_REL_PATH}"
        if not _download_file_atomic(db_url, db_file, base_headers, timeout=45):
            return {}
        _cleanup_old_cached_files(LIVE_CACHE_DIR, "scout_warehouse_", ".duckdb", keep=db_file)

    logs_file = LIVE_CACHE_DIR / f"etl_run_logs_{version}.parquet"
    if not logs_file.exists() or logs_file.stat().st_size == 0:
        logs_url = f"https://raw.githubusercontent.com/{repo}/{ref}/{GITHUB_LOGS_REL_PATH}"
        if _download_file_atomic(logs_url, logs_file, base_headers, timeout=15):
            _cleanup_old_cached_files(LIVE_CACHE_DIR, "etl_run_logs_", ".parquet", keep=logs_file)

    health_file = LIVE_CACHE_DIR / f"dbt_health_summary_{version}.json"
    if not health_file.exists() or health_file.stat().st_size == 0:
        health_url = f"https://raw.githubusercontent.com/{repo}/{ref}/{GITHUB_HEALTH_REL_PATH}"
        if _download_file_atomic(health_url, health_file, base_headers, timeout=15):
            _cleanup_old_cached_files(LIVE_CACHE_DIR, "dbt_health_summary_", ".json", keep=health_file)

    return {
        "db_path": str(db_file),
        "logs_path": str(logs_file) if logs_file.exists() else None,
        "health_path": str(health_file) if health_file.exists() else None,
        "version": f"github-{version}",
        "label": label,
    }


def resolve_data_source(
    source_mode: str = "auto",
) -> tuple[Optional[str], Optional[str], Optional[str], str, str, Optional[str]]:
    """Resolve active warehouse source.

    Modes:
      - 'auto': MotherDuck if configured; GitHub Live on Streamlit Cloud; Local DuckDB on desktop.
      - 'local': Prefer local DuckDB file.
      - 'github': Force GitHub Live sync from main branch.

    Returns:
      (db_path, logs_path, health_path, version_key, connection_label, motherduck_token)
    """
    token = _get_setting("MOTHERDUCK_TOKEN")
    if not token and hasattr(st, "secrets"):
        try:
            if "motherduck" in st.secrets:
                token = st.secrets["motherduck"].get("token")
        except Exception:
            token = None

    if source_mode == "auto" and token:
        return None, None, None, "motherduck", "MotherDuck Cloud (md:il_scout_engine)", token

    env_sync = (_get_setting("GITHUB_DATA_SYNC", "true") or "true").strip().lower()
    sync_disabled = env_sync in ("false", "0", "no", "off")
    force_github = source_mode == "github" or (source_mode == "auto" and env_sync == "force")

    local_db = _find_local_db()
    prefer_github = (
        force_github
        or (source_mode == "auto" and (_is_cloud_runtime() or local_db is None) and not sync_disabled)
    )

    if prefer_github and not sync_disabled:
        live = sync_live_github_artifacts()
        if live.get("db_path") and Path(live["db_path"]).exists():
            return (
                live["db_path"],
                live.get("logs_path"),
                live.get("health_path"),
                live["version"],
                live["label"],
                None,
            )

    if local_db is not None:
        stat = local_db.stat()
        version_key = f"local-{stat.st_mtime_ns}-{stat.st_size}"
        return (
            str(local_db),
            None,
            None,
            version_key,
            f"Local DuckDB ({local_db.as_posix()})",
            None,
        )

    if source_mode == "local" and not sync_disabled:
        live = sync_live_github_artifacts()
        if live.get("db_path") and Path(live["db_path"]).exists():
            return (
                live["db_path"],
                live.get("logs_path"),
                live.get("health_path"),
                live["version"],
                live["label"],
                None,
            )

    return None, None, None, "memory", "DuckDB In-Memory (Empty Fallback)", None


@st.cache_resource(ttl=300, max_entries=2)
def get_db_connection(
    db_path: Optional[str],
    version_key: str,
    motherduck_token: Optional[str],
) -> tuple[duckdb.DuckDBPyConnection, str]:
    """Open a read-only DuckDB/MotherDuck connection keyed by active data version."""
    _ = version_key

    if motherduck_token:
        try:
            conn_str = f"md:il_scout_engine?motherduck_token={motherduck_token}"
            con = duckdb.connect(conn_str, read_only=True)
            return con, "MotherDuck Cloud (md:il_scout_engine)"
        except Exception as e:
            st.warning(f"MotherDuck connection error ({e}). Falling back to local warehouse.")

    if db_path and Path(db_path).exists():
        con = duckdb.connect(db_path, read_only=True)
        return con, db_path

    local_db = _find_local_db()
    if local_db is not None:
        con = duckdb.connect(str(local_db), read_only=True)
        return con, f"Local DuckDB ({local_db.as_posix()})"

    con = duckdb.connect(":memory:")
    return con, "DuckDB In-Memory (Empty Fallback)"


def _get_tables(_con: duckdb.DuckDBPyConnection) -> set[str]:
    try:
        return {r[0] for r in _con.execute("SHOW TABLES").fetchall()}
    except Exception:
        return set()


@st.cache_data(ttl=60)
def load_latest_match_date(_con: duckdb.DuckDBPyConnection, data_version: str = "") -> Optional[str]:
    """Return latest match date (YYYY-MM-DD) present in fact_match_appearances."""
    _ = data_version
    tables = _get_tables(_con)
    if not {"fact_match_appearances", "dim_dates"}.issubset(tables):
        return None
    try:
        row = _con.execute(
            """
            SELECT MAX(d.full_date)
            FROM fact_match_appearances f
            JOIN dim_dates d ON f.date_key = d.date_key
            """
        ).fetchone()
        return str(row[0])[:10] if row and row[0] is not None else None
    except Exception:
        return None


@st.cache_data(ttl=60)
def load_leagues_catalog(_con: duckdb.DuckDBPyConnection, data_version: str = "") -> pd.DataFrame:
    """Load configured divisions from dim_leagues."""
    _ = data_version
    if "dim_leagues" not in _get_tables(_con):
        return pd.DataFrame()
    try:
        return _con.execute(
            "SELECT league_id, league_name_en, tier, category, region FROM dim_leagues ORDER BY tier, league_name_en"
        ).df()
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=60)
def load_prospects_data(_con: duckdb.DuckDBPyConnection, data_version: str = "") -> pd.DataFrame:
    """Load breakout prospects joined with English league metadata (schema-defensive)."""
    _ = data_version
    tables = _get_tables(_con)
    if "mart_breakout_prospects" not in tables:
        return pd.DataFrame()
    try:
        if "dim_leagues" in tables:
            query = """
                SELECT
                    p.*,
                    COALESCE(l.region, 'Unknown') AS region,
                    COALESCE(l.league_name_en, p.league_name_en) AS league_name_en_resolved
                FROM mart_breakout_prospects p
                LEFT JOIN dim_leagues l ON p.league_id = l.league_id
                ORDER BY p.breakout_index DESC, p.minutes_played DESC, p.goals DESC
            """
        else:
            query = (
                "SELECT *, 'Unknown' AS region, league_name_en AS league_name_en_resolved "
                "FROM mart_breakout_prospects "
                "ORDER BY breakout_index DESC, minutes_played DESC, goals DESC"
            )
        df = _con.execute(query).df()
        if df.empty:
            return df

        if "league_name_en_resolved" in df.columns:
            df["league_name_en"] = df["league_name_en_resolved"]
            df = df.drop(columns=["league_name_en_resolved"])

        # Schema-defensive defaults for older GitHub warehouse snapshots
        for col, default in (
            ("yellow_cards", 0),
            ("red_cards", 0),
            ("pct_available_minutes", 0.0),
            ("season_avg_minutes", 0.0),
            ("minutes_trend_delta", 0.0),
        ):
            if col not in df.columns:
                df[col] = default

        if "birth_date" in df.columns:
            df["birth_year"] = pd.to_datetime(df["birth_date"], errors="coerce").dt.year
        return df
    except Exception as e:
        st.error(f"Error loading breakout prospects: {e}")
        return pd.DataFrame()


@st.cache_data(ttl=60)
def load_player_match_history(
    _con: duckdb.DuckDBPyConnection,
    player_id: int,
    data_version: str = "",
) -> pd.DataFrame:
    """Load chronological match-by-match appearances for a specific player."""
    _ = data_version
    tables = _get_tables(_con)
    if "fact_match_appearances" not in tables:
        return pd.DataFrame()
    try:
        league_select = "COALESCE(l.league_name_en, 'Unknown League') AS league_name_en," if "dim_leagues" in tables else "'Unknown League' AS league_name_en,"
        league_join = "LEFT JOIN dim_leagues l ON f.league_id = l.league_id" if "dim_leagues" in tables else ""
        query = f"""
            SELECT
                f.match_id,
                f.player_id,
                f.team_id,
                f.league_id,
                {league_select}
                f.date_key,
                d.full_date,
                t.team_name_normalized AS team_name,
                opp.team_name_normalized AS opponent_name,
                f.minutes_played,
                f.goals_scored,
                f.is_starter,
                f.sub_in_minute,
                f.sub_out_minute,
                f.yellow_cards,
                f.red_cards,
                f.is_clean_sheet
            FROM fact_match_appearances f
            LEFT JOIN dim_dates d ON f.date_key = d.date_key
            LEFT JOIN dim_teams t ON f.team_id = t.team_id
            LEFT JOIN dim_teams opp ON f.opponent_team_id = opp.team_id
            {league_join}
            WHERE f.player_id = ?
            ORDER BY d.full_date ASC, f.match_id ASC
        """
        df = _con.execute(query, [int(player_id)]).df()
        if not df.empty:
            df["rolling_avg_mins_5"] = df["minutes_played"].rolling(window=5, min_periods=1).mean().round(1)
        return df
    except Exception as e:
        st.error(f"Error loading player match history: {e}")
        return pd.DataFrame()


@st.cache_data(ttl=60)
def load_player_scd2_history(
    _con: duckdb.DuckDBPyConnection,
    player_id: int,
    data_version: str = "",
) -> pd.DataFrame:
    """Load SCD Type 2 club transfer history, collapsing duplicate contiguous stints."""
    _ = data_version
    tables = _get_tables(_con)
    if "snap_players_scd2" not in tables:
        return pd.DataFrame()
    try:
        has_dim_leagues = "dim_leagues" in tables
        league_expr = (
            "COALESCE(dl.league_name_en, s.current_league_name, 'Unknown')"
            if has_dim_leagues
            else "COALESCE(s.current_league_name, 'Unknown')"
        )
        league_join = "LEFT JOIN dim_leagues dl ON s.current_league_id = dl.league_id" if has_dim_leagues else ""

        query = f"""
            WITH raw_stints AS (
                SELECT
                    s.player_id,
                    s.full_name,
                    s.current_team_id,
                    COALESCE(s.current_team_name_normalized, s.current_team_name) AS team_name,
                    s.current_league_id,
                    {league_expr} AS league_name,
                    s.dbt_valid_from,
                    s.dbt_valid_to
                FROM snap_players_scd2 s
                {league_join}
                WHERE s.player_id = ?
            ),
            marked AS (
                SELECT
                    *,
                    CASE
                        WHEN LAG(COALESCE(team_name, '')) OVER (ORDER BY dbt_valid_from) = COALESCE(team_name, '')
                         AND LAG(COALESCE(CAST(current_league_id AS VARCHAR), '')) OVER (ORDER BY dbt_valid_from) = COALESCE(CAST(current_league_id AS VARCHAR), '')
                        THEN 0
                        ELSE 1
                    END AS is_new_stint
                FROM raw_stints
            ),
            grouped AS (
                SELECT
                    *,
                    SUM(is_new_stint) OVER (ORDER BY dbt_valid_from) AS stint_grp
                FROM marked
            )
            SELECT
                player_id,
                ARG_MAX(full_name, dbt_valid_from) AS full_name,
                ARG_MAX(current_team_id, dbt_valid_from) AS current_team_id,
                ARG_MAX(team_name, dbt_valid_from) AS team_name,
                ARG_MAX(league_name, dbt_valid_from) AS league_name,
                MIN(dbt_valid_from) AS dbt_valid_from,
                CASE
                    WHEN BOOL_OR(dbt_valid_to IS NULL) THEN NULL
                    ELSE MAX(dbt_valid_to)
                END AS dbt_valid_to,
                BOOL_OR(dbt_valid_to IS NULL) AS is_current
            FROM grouped
            GROUP BY player_id, stint_grp
            ORDER BY dbt_valid_from ASC
        """
        return _con.execute(query, [int(player_id)]).df()
    except Exception as e:
        st.error(f"Error loading SCD2 transfer history: {e}")
        return pd.DataFrame()


@st.cache_data(ttl=60)
def load_division_summary(_con: duckdb.DuckDBPyConnection, data_version: str = "") -> pd.DataFrame:
    """Aggregate benchmark statistics across all configured divisions."""
    _ = data_version
    tables = _get_tables(_con)
    if not {"dim_leagues", "fact_match_appearances", "mart_breakout_prospects"}.issubset(tables):
        return pd.DataFrame()
    try:
        query = """
            WITH match_agg AS (
                SELECT
                    league_id,
                    COUNT(DISTINCT match_id) AS matches_count,
                    SUM(goals_scored) AS total_goals,
                    COUNT(DISTINCT player_id) AS active_players
                FROM fact_match_appearances
                GROUP BY league_id
            ),
            prospect_agg AS (
                SELECT
                    league_id,
                    COUNT(*) AS qualified_prospects,
                    ROUND(AVG(CASE WHEN is_u21 THEN 100.0 ELSE 0.0 END), 1) AS u21_share_pct,
                    ROUND(AVG(age), 1) AS avg_age,
                    ARG_MAX(player_name, breakout_index) AS top_prospect,
                    MAX(breakout_index) AS top_breakout_index
                FROM mart_breakout_prospects
                GROUP BY league_id
            )
            SELECT
                l.league_name_en AS league,
                l.tier,
                l.region,
                COALESCE(m.matches_count, 0) AS matches,
                COALESCE(m.active_players, 0) AS active_players,
                COALESCE(p.qualified_prospects, 0) AS prospects,
                COALESCE(p.u21_share_pct, 0.0) AS u21_share_pct,
                p.avg_age,
                CASE
                    WHEN COALESCE(m.matches_count, 0) > 0
                    THEN ROUND(CAST(m.total_goals AS DOUBLE) / m.matches_count, 2)
                    ELSE 0.0
                END AS goals_per_match,
                p.top_prospect,
                COALESCE(p.top_breakout_index, 0.0) AS top_index
            FROM dim_leagues l
            LEFT JOIN match_agg m ON l.league_id = m.league_id
            LEFT JOIN prospect_agg p ON l.league_id = p.league_id
            ORDER BY l.tier, l.league_name_en
        """
        return _con.execute(query).df()
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=60)
def load_club_youth_pipeline(
    _con: duckdb.DuckDBPyConnection,
    limit: int = 15,
    data_version: str = "",
) -> pd.DataFrame:
    """Rank senior clubs giving the most match minutes to U21 players."""
    _ = data_version
    tables = _get_tables(_con)
    if not {"fact_match_appearances", "dim_players", "dim_teams", "dim_leagues"}.issubset(tables):
        return pd.DataFrame()
    try:
        query = """
            SELECT
                t.team_name_normalized AS club,
                l.league_name_en AS league,
                l.tier,
                COUNT(DISTINCT CASE WHEN p.is_u21 AND f.minutes_played > 0 THEN f.player_id END) AS u21_players,
                COALESCE(SUM(CASE WHEN p.is_u21 THEN f.minutes_played ELSE 0 END), 0) AS u21_minutes,
                COALESCE(SUM(CASE WHEN p.is_u21 THEN f.goals_scored ELSE 0 END), 0) AS u21_goals,
                COALESCE(SUM(f.minutes_played), 0) AS total_minutes,
                CASE
                    WHEN COALESCE(SUM(f.minutes_played), 0) > 0
                    THEN ROUND(SUM(CASE WHEN p.is_u21 THEN f.minutes_played ELSE 0 END) * 100.0 / SUM(f.minutes_played), 1)
                    ELSE 0.0
                END AS u21_minutes_share_pct
            FROM fact_match_appearances f
            JOIN dim_players p ON f.player_id = p.player_id
            JOIN dim_teams t ON f.team_id = t.team_id
            JOIN dim_leagues l ON f.league_id = l.league_id
            WHERE l.category = 'Senior'
            GROUP BY t.team_name_normalized, l.league_name_en, l.tier
            HAVING u21_minutes > 0
            ORDER BY u21_minutes DESC
            LIMIT ?
        """
        return _con.execute(query, [int(limit)]).df()
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=60)
def load_scd2_transfer_feed(
    _con: duckdb.DuckDBPyConnection,
    limit: int = 50,
    data_version: str = "",
) -> pd.DataFrame:
    """Return players whose SCD Type 2 snapshot records at least one club or league change."""
    _ = data_version
    tables = _get_tables(_con)
    if "snap_players_scd2" not in tables:
        return pd.DataFrame()
    try:
        league_expr = (
            "COALESCE(dl.league_name_en, s.current_league_name, 'Unknown')"
            if "dim_leagues" in tables
            else "COALESCE(s.current_league_name, 'Unknown')"
        )
        league_join = "LEFT JOIN dim_leagues dl ON s.current_league_id = dl.league_id" if "dim_leagues" in tables else ""
        query = f"""
            WITH raw_stints AS (
                SELECT
                    s.player_id,
                    s.full_name,
                    COALESCE(s.current_team_name_normalized, s.current_team_name, 'Unknown') AS club_name,
                    s.current_league_id,
                    {league_expr} AS league_name,
                    s.dbt_valid_from,
                    s.dbt_valid_to
                FROM snap_players_scd2 s
                {league_join}
            ),
            marked AS (
                SELECT
                    *,
                    CASE
                        WHEN LAG(club_name) OVER (PARTITION BY player_id ORDER BY dbt_valid_from) = club_name
                         AND LAG(COALESCE(CAST(current_league_id AS VARCHAR), '')) OVER (PARTITION BY player_id ORDER BY dbt_valid_from)
                             = COALESCE(CAST(current_league_id AS VARCHAR), '')
                        THEN 0
                        ELSE 1
                    END AS is_new_stint
                FROM raw_stints
            ),
            grouped AS (
                SELECT
                    *,
                    SUM(is_new_stint) OVER (PARTITION BY player_id ORDER BY dbt_valid_from) AS stint_grp
                FROM marked
            ),
            stints AS (
                SELECT
                    player_id,
                    ARG_MAX(full_name, dbt_valid_from) AS player_name,
                    ARG_MAX(club_name, dbt_valid_from) AS club_name,
                    ARG_MAX(league_name, dbt_valid_from) AS league_name,
                    MIN(dbt_valid_from) AS started_at
                FROM grouped
                GROUP BY player_id, stint_grp
            ),
            transitions AS (
                SELECT
                    player_id,
                    player_name,
                    LAG(club_name) OVER (PARTITION BY player_id ORDER BY started_at) AS from_club,
                    LAG(league_name) OVER (PARTITION BY player_id ORDER BY started_at) AS from_league,
                    club_name AS to_club,
                    league_name AS to_league,
                    started_at AS recorded_at
                FROM stints
            )
            SELECT
                player_id,
                player_name,
                from_club,
                from_league,
                to_club,
                to_league,
                CAST(recorded_at AS DATE) AS recorded_date
            FROM transitions
            WHERE from_club IS NOT NULL
            ORDER BY recorded_at DESC
            LIMIT ?
        """
        return _con.execute(query, [int(limit)]).df()
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=60)
def load_warehouse_overview(_con: duckdb.DuckDBPyConnection, data_version: str = "") -> dict[str, Any]:
    """Return high-level counts and table inventory for hero pills and Tab 5."""
    _ = data_version
    tables = _get_tables(_con)
    try:
        matches_cnt = (
            _con.execute("SELECT COUNT(DISTINCT match_id) FROM fact_match_appearances").fetchone()[0]
            if "fact_match_appearances" in tables
            else 0
        )
        players_cnt = (
            _con.execute("SELECT COUNT(DISTINCT player_id) FROM dim_players").fetchone()[0]
            if "dim_players" in tables
            else 0
        )
        events_cnt = (
            _con.execute("SELECT COUNT(*) FROM fact_match_events").fetchone()[0]
            if "fact_match_events" in tables
            else 0
        )
        inventory: list[dict[str, Any]] = []
        for t in [
            "dim_dates",
            "dim_leagues",
            "dim_players",
            "dim_teams",
            "fact_match_appearances",
            "fact_match_events",
            "mart_player_season_stats",
            "mart_breakout_prospects",
            "snap_players_scd2",
        ]:
            if t in tables:
                cnt = _con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                if t.startswith("mart_"):
                    layer = "Gold Mart"
                elif t.startswith("fact_"):
                    layer = "Silver Fact"
                elif t.startswith("snap_"):
                    layer = "SCD2 Snapshot"
                else:
                    layer = "Silver Dimension"
                inventory.append({
                    "Table": t,
                    "Layer": layer,
                    "Rows": int(cnt),
                    "Status": "🟢 Ready",
                })
        # Data completeness: verified DOBs & masked player names
        dob_known = (
            _con.execute("SELECT COUNT(*) FROM dim_players WHERE birth_date IS NOT NULL").fetchone()[0]
            if "dim_players" in tables
            else 0
        )
        # Per-league latest match date freshness
        freshness_rows: list[dict[str, Any]] = []
        if {"dim_leagues", "fact_match_appearances", "dim_dates"}.issubset(tables):
            f_df = _con.execute(
                """
                SELECT
                    l.league_name_en AS League,
                    l.tier AS Tier,
                    COUNT(DISTINCT f.match_id) AS Matches,
                    CAST(MAX(d.full_date) AS VARCHAR) AS "Latest Match"
                FROM dim_leagues l
                LEFT JOIN fact_match_appearances f ON l.league_id = f.league_id
                LEFT JOIN dim_dates d ON f.date_key = d.date_key
                GROUP BY l.league_name_en, l.tier
                ORDER BY l.tier, l.league_name_en
                """
            ).df()
            freshness_rows = f_df.to_dict("records")

        return {
            "matches_count": int(matches_cnt),
            "players_count": int(players_cnt),
            "players_with_dob": int(dob_known),
            "events_count": int(events_cnt),
            "freshness": pd.DataFrame(freshness_rows) if freshness_rows else pd.DataFrame(),
            "inventory": pd.DataFrame(inventory) if inventory else pd.DataFrame(),
        }
    except Exception:
        return {
            "matches_count": 0,
            "players_count": 0,
            "players_with_dob": 0,
            "events_count": 0,
            "freshness": pd.DataFrame(),
            "inventory": pd.DataFrame(),
        }


@st.cache_data(ttl=60)
def load_etl_run_logs(live_logs_path: Optional[str] = None, data_version: str = "") -> pd.DataFrame:
    """Load live ETL audit logs from synced GitHub parquet or local file."""
    _ = data_version
    candidate_paths: list[Path] = []
    if live_logs_path:
        candidate_paths.append(Path(live_logs_path))
    candidate_paths.extend([
        Path("data/bronze/etl_run_logs.parquet"),
        Path("../data/bronze/etl_run_logs.parquet"),
    ])
    for p in candidate_paths:
        if p.exists():
            try:
                df = pd.read_parquet(p)
                if not df.empty and "started_at" in df.columns:
                    df = df.sort_values(by="started_at", ascending=False)
                return df
            except Exception as e:
                st.error(f"Error reading ETL log file {p}: {e}")
    return pd.DataFrame()


@st.cache_data(ttl=60)
def load_dbt_test_status(
    live_health_path: Optional[str] = None,
    data_version: str = "",
) -> dict[str, Any]:
    """Load dbt test results from local run_results.json or cloud-safe summary JSON."""
    _ = data_version
    # 1. Try compact cloud-safe summary first if synced from GitHub
    summary_candidates: list[Path] = []
    if live_health_path:
        summary_candidates.append(Path(live_health_path))

    # 2. Local dbt target/run_results.json (preferred locally right after dbt build)
    run_results_candidates = [
        Path("dbt_project/target/run_results.json"),
        Path("target/run_results.json"),
    ]
    for p in run_results_candidates:
        if p.exists():
            try:
                from src.utils.export_dbt_health import build_dbt_health_summary

                with open(p, "r", encoding="utf-8") as f:
                    raw = json.load(f)
                summary = build_dbt_health_summary(raw)
                summary["details"] = pd.DataFrame(summary.get("details", []))
                summary["source"] = str(p.as_posix())
                return summary
            except Exception as e:
                st.warning(f"Could not parse {p}: {e}")

    # 3. Fallback to committed/synced summary JSON
    summary_candidates.extend([
        Path("data/silver/dbt_health_summary.json"),
        Path("../data/silver/dbt_health_summary.json"),
    ])
    for sp in summary_candidates:
        if sp.exists():
            try:
                with open(sp, "r", encoding="utf-8") as f:
                    summary = json.load(f)
                summary["details"] = pd.DataFrame(summary.get("details", []))
                summary["source"] = str(sp.as_posix())
                return summary
            except Exception:
                continue

    return {}
