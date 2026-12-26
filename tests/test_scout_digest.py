"""Unit tests for the English LTR scouting reporting layer (scout_digest.py)."""

from pathlib import Path
import re
from unittest.mock import patch

import duckdb
import pytest

from src.reporting.scout_digest import (
    REGION_LABELS,
    export_pdf_digest,
    export_whatsapp_digest,
    fetch_top_prospects,
    generate_grounded_blurb,
    generate_scouting_blurbs,
    render_html_digest,
    run_digest,
)


@pytest.fixture
def mock_warehouse_con() -> duckdb.DuckDBPyConnection:
    """Fixture providing an in-memory DuckDB warehouse with dim_leagues and mart_breakout_prospects."""
    con = duckdb.connect(":memory:")

    con.execute("""
        CREATE TABLE dim_leagues (
            league_id BIGINT,
            season_id BIGINT,
            league_name_en VARCHAR,
            league_name_he VARCHAR,
            tier VARCHAR,
            category VARCHAR,
            region VARCHAR
        );
    """)

    con.execute("""
        INSERT INTO dim_leagues VALUES
        (61, 28, 'Liga Alef North', 'ליגה א'' צפון', 'Senior Tier 3', 'Senior', 'North'),
        (62, 28, 'Liga Alef South', 'ליגה א'' דרום', 'Senior Tier 3', 'Senior', 'South'),
        (71, 28, 'Liga Bet North A', 'ליגה ב'' צפון א''', 'Senior Tier 4', 'Senior', 'North'),
        (73, 28, 'Liga Bet South A', 'ליגה ב'' דרום א''', 'Senior Tier 4', 'Senior', 'South');
    """)

    con.execute("""
        CREATE TABLE mart_breakout_prospects (
            prospect_key VARCHAR,
            player_id BIGINT,
            season_id BIGINT,
            league_id BIGINT,
            player_name VARCHAR,
            team_id BIGINT,
            team_name VARCHAR,
            league_name_en VARCHAR,
            tier VARCHAR,
            category VARCHAR,
            birth_date DATE,
            age INTEGER,
            is_u21 BOOLEAN,
            is_u23 BOOLEAN,
            appearances INTEGER,
            starts INTEGER,
            sub_appearances INTEGER,
            minutes_played INTEGER,
            goals INTEGER,
            npg_per_90 DOUBLE,
            total_team_goals INTEGER,
            team_goal_share_pct DOUBLE,
            rolling_avg_minutes_5 DOUBLE,
            rolling_minutes_5 INTEGER,
            rolling_goals_5 INTEGER,
            rolling_npg_per_90 DOUBLE,
            league_z_score DOUBLE,
            goal_share_z_score DOUBLE,
            is_u21_ironman BOOLEAN,
            is_sudden_role_breakout BOOLEAN,
            is_youth_senior_callup BOOLEAN,
            breakout_index DOUBLE,
            calculated_at TIMESTAMP
        );
    """)

    con.execute("""
        INSERT INTO mart_breakout_prospects VALUES
        ('k1', 101, 28, 61, 'Liel Israeli', 501, 'Hapoel Migdal HaEmek', 'Liga Alef North', 'Senior Tier 3', 'Senior', '2005-04-12', 19, true, true, 10, 10, 0, 900, 8, 0.80, 18, 44.4, 90.0, 450, 5, 1.00, 2.45, 2.10, true, true, false, 92.5, current_timestamp),
        ('k2', 102, 28, 62, 'Daniel Cohen', 502, 'Maccabi Yavne', 'Liga Alef South', 'Senior Tier 3', 'Senior', '2004-08-20', 20, true, true, 9, 8, 1, 780, 6, 0.69, 15, 40.0, 85.0, 425, 4, 0.85, 2.10, 1.85, true, false, true, 88.0, current_timestamp),
        ('k3', 103, 28, 61, 'Ori Levi', 503, 'Ironi Nesher', 'Liga Alef North', 'Senior Tier 3', 'Senior', '2005-01-15', 19, true, true, 8, 8, 0, 720, 5, 0.62, 12, 41.7, 90.0, 450, 3, 0.60, 1.95, 1.70, true, false, false, 83.5, current_timestamp),
        ('k4', 104, 28, 62, 'Yonatan Mizrahi', 504, 'Hapoel Herzliya', 'Liga Alef South', 'Senior Tier 3', 'Senior', '2003-11-05', 21, true, true, 10, 9, 1, 810, 7, 0.78, 20, 35.0, 80.0, 400, 4, 0.90, 2.20, 1.50, false, true, false, 81.0, current_timestamp),
        ('k5', 105, 28, 71, 'Itai Berkovich', 505, 'Tzeirei Tamra', 'Liga Bet North A', 'Senior Tier 4', 'Senior', '2006-03-30', 18, true, true, 7, 7, 0, 630, 4, 0.57, 10, 40.0, 90.0, 450, 3, 0.60, 1.80, 1.60, true, false, true, 79.5, current_timestamp),
        ('k6', 106, 28, 73, 'Amit Golan', 506, 'Hapoel Azor', 'Liga Bet South A', 'Senior Tier 4', 'Senior', '2004-06-14', 20, true, true, 8, 6, 2, 600, 4, 0.60, 11, 36.4, 75.0, 375, 2, 0.48, 1.65, 1.40, false, true, false, 76.0, current_timestamp);
    """)

    return con


class TestGroundedScoutingNotes:
    """Verify deterministic, numbers-driven English scouting notes."""

    def test_generate_grounded_blurb_two_sentences(self):
        player = {
            "player_name": "Liel Israeli",
            "age": 19,
            "goals": 8,
            "minutes_played": 900,
            "npg_per_90": 0.8,
            "team_goal_share_pct": 44.4,
            "team_name": "Hapoel Migdal HaEmek",
            "breakout_index": 92.5,
            "league_z_score": 2.45,
            "is_u21_ironman": True,
            "is_sudden_role_breakout": True,
            "is_youth_senior_callup": False,
        }
        note = generate_grounded_blurb(player)
        assert "Liel Israeli (age 19)" in note
        assert "8 goals in 900 minutes" in note
        assert "44.4%" in note
        assert "0.80" in note
        assert "92.5" in note
        assert "U21 Ironman" in note
        assert "sudden role breakout" in note
        sentences = [s.strip() for s in re.split(r"\.\s+(?=[A-Z])", note) if s.strip()]
        assert len(sentences) == 2

    def test_generate_grounded_blurb_omits_missing_age_and_singular_goal(self):
        player = {
            "player_name": "Noa Tal",
            "age": None,
            "goals": 1,
            "minutes_played": 180,
            "npg_per_90": 0.5,
            "team_goal_share_pct": 25.0,
            "team_name": "Ironi Nesher",
            "breakout_index": 18.0,
            "league_z_score": 0.45,
            "is_u21_ironman": False,
            "is_sudden_role_breakout": False,
            "is_youth_senior_callup": False,
        }
        note = generate_grounded_blurb(player)
        assert "None" not in note
        assert "age" not in note.lower()
        assert "1 goal in 180 minutes" in note
        assert "+0.45" in note

    def test_generate_scouting_blurbs_populates_all_players(self):
        players = [{
            "player_id": 104,
            "player_name": "Yonatan Mizrahi",
            "age": 21,
            "goals": 7,
            "minutes_played": 810,
            "npg_per_90": 0.78,
            "team_goal_share_pct": 35.0,
            "team_name": "Hapoel Herzliya",
            "breakout_index": 81.0,
            "league_z_score": 2.2,
            "is_u21_ironman": False,
            "is_sudden_role_breakout": True,
            "is_youth_senior_callup": False,
        }]
        result = generate_scouting_blurbs(players=players)
        assert "Yonatan Mizrahi" in result[0]["scout_note"]
        assert result[0]["ai_blurb"] == result[0]["scout_note"]


class TestDuckDBQueryAndRegionFilter:
    """Verify DuckDB querying, ordering by breakout_index, and region filtering."""

    def test_fetch_top_prospects_all_regions(self, mock_warehouse_con):
        assert REGION_LABELS["all"] == "All Regions"
        prospects = fetch_top_prospects(mock_warehouse_con, region="All", limit=15)
        assert len(prospects) == 6
        scores = [p["breakout_index"] for p in prospects]
        assert scores == sorted(scores, reverse=True)
        assert prospects[0]["rank"] == 1
        assert prospects[0]["player_name"] == "Liel Israeli"
        assert "🛡️ U21 Ironman" in prospects[0]["badges_list"]
        assert "⚡ Sudden Role Breakout" in prospects[0]["badges_list"]

    def test_fetch_top_prospects_filtered_by_north(self, mock_warehouse_con):
        north = fetch_top_prospects(mock_warehouse_con, region="North", limit=15)
        assert len(north) > 0
        assert all(p["region"].lower() == "north" for p in north)
        assert north[0]["player_name"] == "Liel Israeli"

    def test_fetch_top_prospects_filtered_by_south(self, mock_warehouse_con):
        south = fetch_top_prospects(mock_warehouse_con, region="South", limit=15)
        assert len(south) > 0
        assert all(p["region"].lower() == "south" for p in south)
        assert south[0]["player_name"] == "Daniel Cohen"


class TestHTMLRenderingAndEnglishLTR:
    """Verify templates/sunday_digest.html renders clean English LTR format."""

    def test_render_html_contains_dir_ltr_and_english_elements(self, tmp_path):
        prospects = [
            {
                "rank": 1,
                "player_id": 101,
                "player_name": "ליאל ישראלי",
                "team_name": "הפועל מגדל העמק",
                "league_name_en": "Liga Alef North",
                "tier": "Senior Tier 3",
                "region": "North",
                "age": 19,
                "is_u21": True,
                "is_u23": True,
                "appearances": 10,
                "starts": 10,
                "sub_appearances": 0,
                "minutes_played": 900,
                "goals": 8,
                "npg_per_90": 0.80,
                "team_goal_share_pct": 44.4,
                "rolling_goals_5": 5,
                "rolling_npg_per_90": 1.00,
                "league_z_score": 2.45,
                "is_u21_ironman": True,
                "is_sudden_role_breakout": True,
                "is_youth_senior_callup": False,
                "breakout_index": 92.5,
                "scout_note": "ליאל ישראלי (age 19) has logged 8 goals in 900 minutes.",
                "badges_list": ["🛡️ U21 Ironman", "⚡ Sudden Role Breakout"],
            }
        ]

        out_html = tmp_path / "sunday_digest.html"
        html_str = render_html_digest(
            prospects=prospects,
            region="North",
            template_path="templates/sunday_digest.html",
            output_path=str(out_html),
        )

        assert out_html.exists()
        assert 'dir="ltr"' in html_str
        assert 'lang="en"' in html_str
        assert "Weekly Scouting Digest: Breakout Prospects" in html_str
        assert "<bdi>ליאל ישראלי</bdi>" in html_str
        assert "Liga Alef North" in html_str
        assert "U21 Ironman" in html_str
        assert "Analytical Scout Note" in html_str

    def test_render_html_empty_prospects(self, tmp_path):
        out_html = tmp_path / "sunday_digest_empty.html"
        html_str = render_html_digest(
            prospects=[],
            region="South",
            template_path="templates/sunday_digest.html",
            output_path=str(out_html),
        )
        assert out_html.exists()
        assert "No Prospects Matched This Scope" in html_str
        assert 'dir="ltr"' in html_str


class TestWhatsAppTelegramExport:
    """Verify clean English markdown formatting for WhatsApp/Telegram."""

    def test_whatsapp_digest_formatting(self, tmp_path):
        prospects = [
            {
                "rank": 1,
                "player_id": 101,
                "player_name": "Liel Israeli",
                "team_name": "Hapoel Migdal HaEmek",
                "league_name_en": "Liga Alef North",
                "region": "North",
                "age": 19,
                "minutes_played": 900,
                "goals": 8,
                "npg_per_90": 0.80,
                "team_goal_share_pct": 44.4,
                "rolling_goals_5": 5,
                "rolling_npg_per_90": 1.00,
                "league_z_score": 2.45,
                "breakout_index": 92.5,
                "badges_list": ["🛡️ U21 Ironman", "⚡ Sudden Role Breakout"],
                "scout_note": "Liel Israeli (age 19) has logged 8 goals in 900 minutes.",
            }
        ]

        out_txt = tmp_path / "whatsapp_digest.txt"
        digest_text = export_whatsapp_digest(
            prospects=prospects,
            region="North",
            output_path=str(out_txt),
        )

        assert out_txt.exists()
        assert "*Weekly Scouting Digest | IL-Scout-Engine*" in digest_text
        assert "*1. Liel Israeli* (age 19) | *Hapoel Migdal HaEmek*" in digest_text
        assert "*Breakout Index:* *92.5*" in digest_text
        assert "8 goals in 900' (0.80/90) | 44.4% team goal share" in digest_text
        assert "🛡️ U21 Ironman | ⚡ Sudden Role Breakout" in digest_text
        assert "il-scout-engine" in digest_text


class TestEndToEndScoutDigest:
    """Verify end-to-end run_digest orchestrator function."""

    def test_run_digest_end_to_end(self, mock_warehouse_con, tmp_path):
        db_file = tmp_path / "temp_warehouse.duckdb"
        mock_warehouse_con.execute(f"EXPORT DATABASE '{tmp_path}/export_dir'")

        file_con = duckdb.connect(str(db_file))
        file_con.execute(f"IMPORT DATABASE '{tmp_path}/export_dir'")
        file_con.close()

        out_dir = tmp_path / "output_test"
        result = run_digest(
            region="North",
            limit=5,
            db_path=str(db_file),
            output_dir=str(out_dir),
            template_path="templates/sunday_digest.html",
            generate_pdf=False,
        )

        assert result["prospects_count"] > 0
        assert Path(result["html_path"]).exists()
        assert Path(result["whatsapp_path"]).exists()
        html = Path(result["html_path"]).read_text(encoding="utf-8")
        assert html.startswith("<!DOCTYPE html>")
        assert 'lang="en" dir="ltr"' in html

    def test_export_pdf_failsafe(self, tmp_path):
        out_pdf = tmp_path / "test.pdf"
        with patch.dict("sys.modules", {"weasyprint": None, "playwright": None}):
            assert export_pdf_digest("<html><body>Test</body></html>", output_path=str(out_pdf)) is False

    def test_main_handles_cp1252_stdout_with_emojis(self, tmp_path):
        import io
        from src.reporting import scout_digest

        raw_buf = io.BytesIO()
        cp1252_stdout = io.TextIOWrapper(raw_buf, encoding="cp1252", errors="strict")

        fake_result = {
            "region": "All",
            "prospects_count": 3,
            "html_path": str(tmp_path / "sunday_digest.html"),
            "whatsapp_path": str(tmp_path / "whatsapp_digest.txt"),
            "pdf_path": None,
            "prospects": [],
        }

        with (
            patch("sys.stdout", cp1252_stdout),
            patch("sys.argv", ["scout_digest.py", "--region", "All"]),
            patch.object(scout_digest, "run_digest", return_value=fake_result),
        ):
            scout_digest.main()
            cp1252_stdout.flush()

        decoded = raw_buf.getvalue().decode("utf-8")
        assert "Scout Digest Generated Successfully!" in decoded
        assert "Prospects Evaluated: 3" in decoded
