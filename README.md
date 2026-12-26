# il-scout-engine

[![Weekly Scout Sync](https://github.com/Brahamim42/ifl-moneyball/actions/workflows/weekly_scout_sync.yml/badge.svg)](https://github.com/Brahamim42/ifl-moneyball/actions/workflows/weekly_scout_sync.yml)
![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)
![DuckDB + dbt](https://img.shields.io/badge/warehouse-DuckDB%20%7C%20dbt-FFF000.svg)

An automated data pipeline and scouting dashboard for Israel's lower senior football divisions and U19 youth leagues.

- **Data source:** Israel Football Association ([football.org.il](https://www.football.org.il/))
- **dbt Lineage Docs:** [brahamim42.github.io/ifl-moneyball](https://brahamim42.github.io/ifl-moneyball/)

---

## Why This Exists

Clubs in Israel's top two divisions (Ligat Ha'Al and Liga Leumit) use commercial platforms like Wyscout and InStat. Below that—Liga Alef, Liga Bet, Liga Gimel, and the U19 youth leagues—match sheets live as unstructured Hebrew HTML pages with no public API, no cumulative player stats, and no transfer history.

`il-scout-engine` turns those match sheets into a queryable DuckDB warehouse, tracks mid-season club transfers with SCD Type 2 snapshots, ranks undervalued U21/U23 prospects, and publishes both a 5-tab Streamlit explorer and a weekly scouting digest.

---

## Architecture

1. **Ingestion (`src/ingest/`, `src/parsers/`) — Bronze**
   - Concurrent HTTP-first crawler (`urllib.request`, 6 polite workers) with automatic Playwright Chromium fallback if Cloudflare challenges a request.
   - Multi-cycle round discovery handles leagues that split seasons into separate cycles (`סבב 1` / `סבב 2`) without dropping earlier rounds.
   - Pydantic v2 schemas validate match metadata, lineups, cards, substitutions, and player profiles before writing Hive-partitioned Parquet files under `data/bronze/` (with optional Cloudflare R2 / S3 sync).
   - Incremental match watermarking skips already-ingested matches unless within `--lookback-days N`. Every run logs metrics to `data/bronze/etl_run_logs.parquet`.

2. **Warehouse Modeling (`dbt_project/`) — Silver**
   - DuckDB (local) or MotherDuck (prod) orchestrated with `dbt-duckdb`.
   - **Facts:** `fact_match_appearances` (incremental `merge` on `(match_id, player_id)`) and `fact_match_events` (goals, cards, substitutions).
   - **Dimensions:** `dim_players`, `dim_teams` (with Hebrew club-prefix normalization macro), `dim_leagues`, and `dim_dates`.
   - **SCD Type 2 (`snap_players_scd2`):** Tracks club and league changes on `['current_team_name_normalized', 'current_league_id']` so historical goals stay tied to the club a player represented at the time. `dim_players` overlays latest Type 1 attributes (`birth_date`, resolved `current_team_id`, and unmasked names) so late profile enrichment never triggers fake transfer rows.

3. **Scouting Marts (`dbt_project/models/gold/`) — Gold**
   - `mart_player_season_stats`: Season-to-date totals per `(player_id, season_id, league_id)`.
   - `mart_breakout_prospects`: Rolling 5-match window metrics, non-penalty goals per 90 (`npg_per_90`), team goal share, league z-score, availability %, discipline, scouting flags, and a 0–100 `breakout_index`.

4. **Reporting & Explorer (`app.py`, `src/dashboard/`, `src/reporting/`)**
   - Modular 5-tab English LTR Streamlit app (Hebrew player and club names stay isolated in `<bdi>` tags so punctuation and numbers render cleanly).
   - Deterministic, numbers-only weekly HTML and text digest (`output/sunday_digest.html`, `output/whatsapp_digest.txt`).

---

## Covered Leagues

Configured in [`config/leagues.yaml`](config/leagues.yaml) (season `28` — 2026/27):

| League ID | Division | Official IFA Name | Tier | Region |
| :-: | :--- | :--- | :--- | :--- |
| `61` | Liga Alef North | ליגה א' צפון | Senior Tier 3 | North |
| `62` | Liga Alef South | ליגה א' דרום | Senior Tier 3 | South |
| `71` | Liga Bet North A | ליגה ב' צפון א' | Senior Tier 4 | North |
| `72` | Liga Bet North B | ליגה ב' צפון ב' | Senior Tier 4 | North |
| `73` | Liga Bet South A | ליגה ב' דרום א' | Senior Tier 4 | South |
| `74` | Liga Bet South B | ליגה ב' דרום ב' | Senior Tier 4 | South |
| `684` | Liga Gimel South | ליגה ג' דרום | Senior Tier 5 | South |
| `102` | Liga Leumit LaNoar North | ליגה לאומית לנוער צפון | U19 Tier 2 | North |
| `103` | Liga Leumit LaNoar South | ליגה לאומית לנוער דרום | U19 Tier 2 | South |

---

## Star Schema (Silver Layer)

```mermaid
erDiagram
    dim_players {
        bigint player_id PK
        varchar full_name
        date birth_date
        integer age
        boolean is_u21
        boolean is_u23
        bigint current_team_id FK
        bigint current_league_id FK
        timestamp dbt_valid_from
        timestamp dbt_valid_to
    }

    dim_teams {
        bigint team_id PK
        varchar team_name_raw
        varchar team_name_normalized
        varchar club_prefix
        varchar city
    }

    dim_leagues {
        bigint league_id PK
        varchar league_name_en
        varchar league_name_he
        varchar tier
        varchar category
        varchar region
    }

    dim_dates {
        integer date_key PK
        date full_date
        varchar day_name
        boolean is_weekend_matchday
        varchar season_label
    }

    fact_match_appearances {
        varchar appearance_key PK
        bigint match_id
        bigint player_id FK
        bigint team_id FK
        bigint opponent_team_id FK
        bigint league_id FK
        integer date_key FK
        boolean is_starter
        integer minutes_played
        integer goals_scored
        integer yellow_cards
        integer red_cards
        boolean is_clean_sheet
    }

    fact_match_events {
        varchar event_key PK
        bigint match_id
        integer event_seq
        bigint player_id FK
        bigint team_id FK
        bigint league_id FK
        integer date_key FK
        varchar event_type
        integer minute
    }

    dim_players ||--o{ fact_match_appearances : plays
    dim_teams ||--o{ fact_match_appearances : team
    dim_teams ||--o{ fact_match_appearances : opponent
    dim_leagues ||--o{ fact_match_appearances : league
    dim_dates ||--o{ fact_match_appearances : date
    dim_players ||--o{ fact_match_events : involves
    dim_teams ||--o{ fact_match_events : credited
    dim_leagues ||--o{ fact_match_events : league
    dim_dates ||--o{ fact_match_events : date
```

---

## Breakout Index & Scouting Tags

`mart_breakout_prospects` computes a 0–100 composite score from three scouting flags (up to 70 points) and two statistical benchmarks (up to 30 points):

| Component | Max Weight | Definition |
| :--- | :-: | :--- |
| **U21 Ironman** (`is_u21_ironman`) | `25` | Age <= 21 with >= 80% of the club's available senior-league minutes. |
| **Sudden Role Breakout** (`is_sudden_role_breakout`) | `25` | Avg minutes jumped +45+ in the last 3 games vs. the prior 5, or scored off the bench in consecutive games. |
| **Youth-to-Senior Call-Up** (`is_youth_senior_callup`) | `20` | Played in or holds dual registration across both U19 Youth and Senior divisions. |
| **League Z-Score** (`league_z_score`) | `15` | `clamp((league_z_score + 1.0) * 5, 0, 15)` on NPG/90 within division. |
| **Team Goal Share** (`team_goal_share_pct`) | `15` | `clamp(team_goal_share_pct * 0.30, 0, 15)`. |

---

## Dashboard & Weekly Digest

The Streamlit app ([`app.py`](app.py)) has five tabs:

1. **Breakout Radar** — Sidebar filters (tier, region, league, age, minutes, club, tag presets), interactive quadrant scatter plot, leaderboard table, session shortlist builder, and CSV / Markdown brief exports.
2. **Player Deep-Dive** — Cross-league search, multi-club/dual-squad toggle, direct link to the official IFA profile, grounded 2-sentence scout note, match-by-match chart with 5-match rolling minutes trend, 6-axis division percentile radar, game log, and SCD2 transfer timeline.
3. **Head-to-Head** — Side-by-side comparison of any two players with overlaid percentile radar, metric breakdown, and cumulative minutes/goals curves.
4. **League & Transfer Intel** — 9-division benchmark table, top senior clubs giving minutes to U21 players, and a live SCD2 transfer feed.
5. **Pipeline & Health** — Warehouse counts, DOB coverage, per-division freshness, filterable dbt test results (`dbt_health_summary.json`), ETL ingestion chart, and run audit log.

Running `src/reporting/scout_digest.py` generates a standalone HTML report (`output/sunday_digest.html`) and a plain-text WhatsApp/Telegram summary (`output/whatsapp_digest.txt`) for the top 15 prospects.

---

## Automation & Data Quality

- **GitHub Actions (`.github/workflows/weekly_scout_sync.yml`):** Runs on a self-hosted runner every Saturday at 23:30 IST and Sunday at 07:00 IST (plus manual `workflow_dispatch`). Executes the crawler, player enricher, `dbt build`, `export_dbt_health.py`, commits updated Parquet/DuckDB artifacts back to `main`, archives the weekly digest, and publishes `dbt docs` to GitHub Pages. Sends Telegram/webhook alerts if `dbt build` fails.
- **dbt Tests (106 tests):** Schema checks (`unique`, `not_null`, `relationships`, `accepted_values`) plus 5 singular SQL tests (`assert_squad_size`, `assert_valid_minutes_played`, `assert_scd2_no_consecutive_duplicate_club`, `assert_breakout_index_bounds`, `assert_no_future_matches`).
- **Pytest Suite (55 tests):** Covers HTML/Hebrew parsing (including second-yellow cards), watermarking, transfer detection, dbt health export, digest generation, dashboard loaders/charts, and a full Streamlit `AppTest` smoke test.

---

## Running Locally

Requires Python 3.11+ and [`uv`](https://github.com/astral-sh/uv).

```powershell
# Install dependencies (pipeline + dev + dashboard)
uv venv --python 3.12
uv pip install -e ".[dev,dashboard]"

# 1. Crawl recent matches (use --lookback-days 0 to crawl all uningested games)
.\.venv\Scripts\python.exe src/ingest/ifa_crawler.py --lookback-days 7 --no-r2-sync

# 2. Enrich unseen players, missing DOBs, and club transfers
.\.venv\Scripts\python.exe src/ingest/player_enricher.py --no-r2-sync

# 3. Build Silver & Gold tables, run all 106 dbt tests, and export health JSON
cd dbt_project
..\.venv\Scripts\dbt.exe build
cd ..
.\.venv\Scripts\python.exe src/utils/export_dbt_health.py

# 4. Launch the Streamlit dashboard (http://localhost:8501)
.\.venv\Scripts\streamlit.exe run app.py

# 5. (Optional) Generate weekly HTML & text digest
.\.venv\Scripts\python.exe src/reporting/scout_digest.py --region All

# 6. Run unit & UI smoke tests
.\.venv\Scripts\pytest.exe
```

Copy `.env.example` to `.env` if you want to configure MotherDuck, Cloudflare R2, or Telegram failure alerts.

---

## Project Structure

```text
├── .github/workflows/weekly_scout_sync.yml
├── config/leagues.yaml
├── data/
│   ├── bronze/                      # Hive-partitioned Parquet + player cache + ETL logs
│   └── silver/                      # scout_warehouse.duckdb + dbt_health_summary.json
├── dbt_project/
│   ├── macros/                      # Hebrew club name normalization
│   ├── models/{staging,silver,gold}/
│   ├── snapshots/snap_players_scd2.sql
│   └── tests/                       # Singular SQL quality tests
├── docs/architecture.md
├── src/
│   ├── dashboard/                   # theme.py, data_loader.py, charts.py
│   ├── ingest/                      # ifa_crawler.py, player_enricher.py
│   ├── parsers/ifa_parser.py
│   ├── reporting/                   # scout_notes.py, scout_digest.py
│   ├── schemas.py
│   └── utils/                       # export_dbt_health.py, run_logger.py, s3_storage.py
├── templates/sunday_digest.html
├── tests/
├── app.py
├── pyproject.toml
└── requirements.txt
```
