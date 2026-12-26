"""Unit and smoke tests for modular dashboard helpers, health export, and app.py."""

import json
import os
from pathlib import Path
from unittest.mock import patch

import duckdb
import pandas as pd
import pytest

from src.dashboard.charts import (
    build_club_youth_chart,
    build_etl_throughput_chart,
    build_h2h_cumulative_chart,
    build_match_history_chart,
    build_percentile_radar,
    build_scout_quadrant_chart,
)
from src.dashboard.data_loader import (
    load_club_youth_pipeline,
    load_division_summary,
    load_player_match_history,
    load_player_scd2_history,
    load_prospects_data,
    load_scd2_transfer_feed,
    load_warehouse_overview,
)
from src.reporting.scout_notes import (
    SCOUT_TAG_META,
    format_badge_labels,
    generate_grounded_blurb,
    get_primary_tag_label,
)
from src.utils.export_dbt_health import build_dbt_health_summary, export_dbt_health_summary


class TestScoutNotesModule:
    """Verify dependency-free English scout note generator and tag metadata."""

    def test_tag_meta_defines_all_three_flags(self):
        cols = {m["column"] for m in SCOUT_TAG_META}
        assert cols == {"is_u21_ironman", "is_sudden_role_breakout", "is_youth_senior_callup"}

    def test_format_badge_labels_and_primary_tag(self):
        rec = {
            "is_u21_ironman": True,
            "is_sudden_role_breakout": False,
            "is_youth_senior_callup": True,
        }
        assert format_badge_labels(rec) == ["🛡️ U21 Ironman", "🚀 Youth-to-Senior Call-Up"]
        assert get_primary_tag_label(rec) == "U21 Ironman"
        assert get_primary_tag_label({}) == "Production Watchlist"

    def test_generate_grounded_blurb_all_three_flags(self):
        note = generate_grounded_blurb({
            "player_name": "Ariel Test",
            "age": 19,
            "goals": 4,
            "minutes_played": 720,
            "npg_per_90": 0.5,
            "team_goal_share_pct": 33.3,
            "team_name": "Hapoel Test",
            "breakout_index": 82.0,
            "league_z_score": 1.85,
            "is_u21_ironman": True,
            "is_sudden_role_breakout": True,
            "is_youth_senior_callup": True,
        })
        assert "Ariel Test (age 19)" in note
        assert "U21 Ironman" in note
        assert "sudden role breakout" in note
        assert "Youth and Senior squads" in note


class TestExportDbtHealth:
    """Verify compact dbt health summary export for cloud hosting."""

    def test_export_dbt_health_summary_writes_valid_json(self, tmp_path: Path):
        run_results = {
            "metadata": {"generated_at": "2026-12-26T16:00:00Z"},
            "elapsed_time": 3.456,
            "results": [
                {"unique_id": "model.il_scout_engine.dim_players", "status": "success", "execution_time": 0.1},
                {"unique_id": "snapshot.il_scout_engine.snap_players_scd2", "status": "success", "execution_time": 0.2},
                {
                    "unique_id": "test.il_scout_engine.not_null_dim_players_full_name.abc123",
                    "status": "pass",
                    "execution_time": 0.04,
                    "failures": 0,
                },
                {
                    "unique_id": "test.il_scout_engine.assert_breakout_index_bounds.def456",
                    "status": "fail",
                    "execution_time": 0.08,
                    "failures": 2,
                },
            ],
        }
        src = tmp_path / "run_results.json"
        dst = tmp_path / "dbt_health_summary.json"
        src.write_text(json.dumps(run_results), encoding="utf-8")

        summary = export_dbt_health_summary(src, dst)
        assert dst.exists()
        assert summary is not None
        assert summary["total_tests"] == 2
        assert summary["passed"] == 1
        assert summary["failed"] == 1
        assert summary["models_count"] == 1
        assert summary["snapshots_count"] == 1
        # Failed test sorted first
        assert summary["details"][0]["status"] == "FAIL"
        assert summary["details"][0]["model_tested"] == "mart_breakout_prospects"

    def test_build_summary_handles_empty_results(self):
        summary = build_dbt_health_summary({})
        assert summary["total_tests"] == 0
        assert summary["details"] == []


class TestDashboardDataLoaderAndCharts:
    """Verify DuckDB loaders and Plotly figure builders against local warehouse."""

    @pytest.fixture
    def local_con(self) -> duckdb.DuckDBPyConnection:
        db_path = Path("data/silver/scout_warehouse.duckdb")
        if not db_path.exists():
            pytest.skip("Local scout_warehouse.duckdb not available")
        con = duckdb.connect(str(db_path), read_only=True)
        yield con
        con.close()

    def test_loaders_return_expected_english_columns(self, local_con):
        df = load_prospects_data(local_con, "test-v1")
        assert not df.empty
        for col in (
            "player_name",
            "league_name_en",
            "region",
            "yellow_cards",
            "red_cards",
            "pct_available_minutes",
            "minutes_trend_delta",
        ):
            assert col in df.columns

        overview = load_warehouse_overview(local_con, "test-v1")
        assert overview["matches_count"] > 0
        assert overview["players_count"] > 0
        assert not overview["inventory"].empty

        div_df = load_division_summary(local_con, "test-v1")
        assert len(div_df) == 9
        assert "Liga Gimel South" in div_df["league"].tolist()
        assert not df["player_name"].astype(str).str.contains(r"\*").any()

        clubs_df = load_club_youth_pipeline(local_con, limit=10, data_version="test-v1")
        assert not clubs_df.empty

        transfers_df = load_scd2_transfer_feed(local_con, limit=10, data_version="test-v1")
        assert isinstance(transfers_df, pd.DataFrame)

        sample_pid = int(df.iloc[0]["player_id"])
        matches_df = load_player_match_history(local_con, sample_pid, "test-v1")
        assert not matches_df.empty
        assert "rolling_avg_mins_5" in matches_df.columns

        scd2_df = load_player_scd2_history(local_con, sample_pid, "test-v1")
        assert not scd2_df.empty

    def test_chart_builders_return_figures(self, local_con):
        df = load_prospects_data(local_con, "test-charts")
        assert len(build_scout_quadrant_chart(df.head(50), y_metric="npg_per_90", color_by="tier").data) >= 1
        assert len(build_scout_quadrant_chart(df.head(50), y_metric="team_goal_share_pct", color_by="tag").data) >= 1

        pid1 = int(df.iloc[0]["player_id"])
        pid2 = int(df.iloc[1]["player_id"])
        m1 = load_player_match_history(local_con, pid1, "test-charts")
        m2 = load_player_match_history(local_con, pid2, "test-charts")
        assert len(build_match_history_chart(m1).data) >= 2
        assert len(build_h2h_cumulative_chart(m1, "A", m2, "B", metric="minutes_played").data) == 2

        radar = build_percentile_radar(["Mins", "Goals", "NPG/90"], [80, 60, 70], "A", [50, 90, 65], "B")
        assert len(radar.data) == 2

        clubs = load_club_youth_pipeline(local_con, limit=5, data_version="test-charts")
        assert len(build_club_youth_chart(clubs).data) == 1

        logs = pd.DataFrame({
            "started_at": ["2026-12-01T10:00:00Z", "2026-12-08T10:00:00Z"],
            "matches_scraped": [12, 18],
            "rows_written": [400, 600],
        })
        assert len(build_etl_throughput_chart(logs).data) == 2


class TestStreamlitAppSmoke:
    """Smoke test full app.py render using Streamlit AppTest with local DuckDB."""

    def test_local_source_prefers_silver_scout_warehouse(self):
        from src.dashboard.data_loader import resolve_data_source

        with patch.dict(os.environ, {"GITHUB_DATA_SYNC": "false", "MOTHERDUCK_TOKEN": ""}, clear=False):
            db_path, _, _, _, label, _ = resolve_data_source("local")
            assert db_path is not None
            assert db_path.replace("\\", "/").endswith("data/silver/scout_warehouse.duckdb")
            assert "scout_warehouse.duckdb" in label

    def test_app_renders_without_exception(self):
        from streamlit.testing.v1 import AppTest

        with patch.dict(os.environ, {"GITHUB_DATA_SYNC": "false", "MOTHERDUCK_TOKEN": ""}, clear=False):
            app_path = Path(__file__).resolve().parent.parent / "app.py"
            at = AppTest.from_file(str(app_path), default_timeout=30)
            at.run()
            assert not at.exception, f"Streamlit app raised exception: {at.exception}"
            assert len(at.tabs) == 5
            rendered_md = "\n".join(m.value for m in at.markdown)
            assert "2026-12-26" in rendered_md
            assert "9 Divisions" in rendered_md
