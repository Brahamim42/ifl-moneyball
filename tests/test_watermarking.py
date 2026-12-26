"""Unit tests for Bronze incremental watermarking and idempotent Parquet writing."""

from datetime import date, timedelta
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.ingest.ifa_crawler import (
    get_existing_match_watermark,
    write_matches_and_appearances,
)
from src.ingest.player_enricher import (
    append_player_snapshots,
    filter_players_needing_enrichment,
    get_existing_player_cache,
)
from src.schemas import MatchMetadata, PlayerAppearance, PlayerSnapshot


@pytest.fixture
def temp_bronze_dir(tmp_path: Path) -> Path:
    """Fixture providing an isolated temporary bronze directory."""
    bronze_dir = tmp_path / "data" / "bronze"
    bronze_dir.mkdir(parents=True, exist_ok=True)
    return bronze_dir


class TestMatchWatermarking:
    """Tests for incremental match watermarking in ifa_crawler."""

    def test_watermark_empty_bronze_returns_empty(self, temp_bronze_dir: Path):
        """When no matches exist in Bronze, watermark must be empty (all matches scraped)."""
        skip_ids = get_existing_match_watermark(
            bronze_dir=temp_bronze_dir,
            season_id=28,
            league_id=61,
            lookback_days=None,
        )
        assert skip_ids == set()

    def test_watermark_skips_all_existing_without_lookback(self, temp_bronze_dir: Path):
        """Without lookback_days, all matches present in Bronze must be skipped."""
        matches = [
            MatchMetadata(
                match_id=101,
                season_id=28,
                league_id=61,
                match_date=date(2026, 9, 1),
                home_team_name="קבוצה א",
                away_team_name="קבוצה ב",
            ),
            MatchMetadata(
                match_id=102,
                season_id=28,
                league_id=61,
                match_date=date(2026, 9, 8),
                home_team_name="קבוצה ג",
                away_team_name="קבוצה ד",
            ),
        ]
        write_matches_and_appearances(
            bronze_dir=temp_bronze_dir,
            season_id=28,
            league_id=61,
            matches=matches,
            appearances=[],
            sync_r2=False,
        )

        skip_ids = get_existing_match_watermark(
            bronze_dir=temp_bronze_dir,
            season_id=28,
            league_id=61,
            lookback_days=None,
        )
        assert skip_ids == {101, 102}

    def test_watermark_with_lookback_allows_recent_matches(self, temp_bronze_dir: Path):
        """With lookback_days=7, matches within the last 7 days must NOT be skipped."""
        today = date.today()
        recent_date = today - timedelta(days=2)
        old_date = today - timedelta(days=20)

        matches = [
            MatchMetadata(
                match_id=201,  # Old match (> 7 days) -> should be skipped
                season_id=28,
                league_id=61,
                match_date=old_date,
                home_team_name="קבוצה א",
                away_team_name="קבוצה ב",
            ),
            MatchMetadata(
                match_id=202,  # Recent match (within 7 days) -> must NOT be skipped (eligible for re-fetch)
                season_id=28,
                league_id=61,
                match_date=recent_date,
                home_team_name="קבוצה ג",
                away_team_name="קבוצה ד",
            ),
        ]
        write_matches_and_appearances(
            bronze_dir=temp_bronze_dir,
            season_id=28,
            league_id=61,
            matches=matches,
            appearances=[],
            sync_r2=False,
        )

        skip_ids = get_existing_match_watermark(
            bronze_dir=temp_bronze_dir,
            season_id=28,
            league_id=61,
            lookback_days=7,
        )

        # 201 is older than 7 days -> skip
        assert 201 in skip_ids
        # 202 is within 7 days -> do not skip (re-fetch for late corrections)
        assert 202 not in skip_ids

    def test_idempotent_write_does_not_duplicate_rows(self, temp_bronze_dir: Path):
        """Re-ingesting an updated match must replace the existing row, not duplicate it."""
        match_v1 = MatchMetadata(
            match_id=301,
            season_id=28,
            league_id=61,
            match_date=date(2026, 9, 1),
            home_team_name="קבוצה א",
            away_team_name="קבוצה ב",
            home_score=1,
            away_score=0,
        )
        app_v1 = PlayerAppearance(
            match_id=301,
            player_id=501,
            team_side="home",
            team_name="קבוצה א",
            player_name="שחקן א",
            is_starter=True,
            season_id=28,
            league_id=61,
        )

        # Initial write
        write_matches_and_appearances(
            bronze_dir=temp_bronze_dir,
            season_id=28,
            league_id=61,
            matches=[match_v1],
            appearances=[app_v1],
            sync_r2=False,
        )

        # Second write (stat correction: home_score changed to 2)
        match_v2 = MatchMetadata(
            match_id=301,
            season_id=28,
            league_id=61,
            match_date=date(2026, 9, 1),
            home_team_name="קבוצה א",
            away_team_name="קבוצה ב",
            home_score=2,  # corrected score
            away_score=0,
        )
        app_v2 = PlayerAppearance(
            match_id=301,
            player_id=501,
            team_side="home",
            team_name="קבוצה א",
            player_name="שחקן א",
            is_starter=True,
            goals_scored=1,  # added goal
            season_id=28,
            league_id=61,
        )

        write_matches_and_appearances(
            bronze_dir=temp_bronze_dir,
            season_id=28,
            league_id=61,
            matches=[match_v2],
            appearances=[app_v2],
            sync_r2=False,
        )

        matches_file = temp_bronze_dir / "season_id=28" / "league_id=61" / "matches.parquet"
        apps_file = temp_bronze_dir / "season_id=28" / "league_id=61" / "appearances.parquet"

        m_table = pq.read_table(matches_file)
        a_table = pq.read_table(apps_file)

        # Ensure no duplicated rows
        assert len(m_table) == 1
        assert len(a_table) == 1
        # Ensure updated values are present
        assert m_table["home_score"][0].as_py() == 2
        assert a_table["goals_scored"][0].as_py() == 1


class TestPlayerBioCacheFilter:
    """Tests for player profile enrichment filtering and bio cache."""

    def test_filter_unseen_players(self):
        """Unseen player_ids must always be flagged for profile scraping."""
        existing_cache = {
            1001: {"current_team_id": 50, "birth_date": date(2003, 1, 1)},
        }
        candidates = [
            {"player_id": 1001, "team_id": 50, "league_id": 61},  # Seen, same team
            {"player_id": 2002, "team_id": 60, "league_id": 61},  # Unseen
        ]

        needed = filter_players_needing_enrichment(candidates, existing_cache)
        assert len(needed) == 1
        assert needed[0]["player_id"] == 2002

    def test_filter_club_transfer_triggers_enrichment(self):
        """When an existing player appears with a different team_id, trigger enrichment."""
        existing_cache = {
            1001: {"current_team_id": 50, "birth_date": date(2003, 1, 1)},
        }
        candidates = [
            {"player_id": 1001, "team_id": 75, "league_id": 61},  # Changed from team 50 to 75
        ]

        needed = filter_players_needing_enrichment(candidates, existing_cache)
        assert len(needed) == 1
        assert needed[0]["player_id"] == 1001
        assert needed[0]["team_id"] == 75

    def test_filter_same_club_is_skipped(self):
        """When an existing player appears with the same team_id and has DOB, skip scraping."""
        existing_cache = {
            1001: {"current_team_id": 50, "birth_date": date(2003, 1, 1)},
        }
        candidates = [
            {"player_id": 1001, "team_id": 50, "league_id": 61},  # Same team & has DOB
        ]

        needed = filter_players_needing_enrichment(candidates, existing_cache)
        assert len(needed) == 0

    def test_filter_missing_dob_triggers_reenrichment(self):
        """Cached players missing birth_date must be re-enriched to self-heal ages."""
        existing_cache = {
            1001: {"current_team_id": 50, "birth_date": None},
        }
        candidates = [
            {"player_id": 1001, "team_id": 50, "league_id": 61},
        ]

        needed = filter_players_needing_enrichment(candidates, existing_cache)
        assert len(needed) == 1
        assert needed[0]["player_id"] == 1001

    def test_append_snapshots_persists_history(self, temp_bronze_dir: Path):
        """Snapshots must append to bronze_players.parquet maintaining historical records."""
        from datetime import datetime, timezone

        players_path = temp_bronze_dir / "players" / "bronze_players.parquet"

        # Snapshot 1
        s1 = PlayerSnapshot(
            scraped_at=datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc),
            player_id=1001,
            birth_date=date(2003, 5, 12),
            current_team_id=50,
            current_league_id=61,
            full_name="דניאל כהן",
        )
        append_player_snapshots(players_path, [s1], sync_r2=False)

        cache1 = get_existing_player_cache(players_path)
        assert 1001 in cache1
        assert cache1[1001]["current_team_id"] == 50

        # Snapshot 2 (transfer to team 75)
        s2 = PlayerSnapshot(
            scraped_at=datetime(2026, 10, 15, 12, 0, tzinfo=timezone.utc),
            player_id=1001,
            birth_date=date(2003, 5, 12),
            current_team_id=75,
            current_league_id=61,
            full_name="דניאל כהן",
        )
        append_player_snapshots(players_path, [s2], sync_r2=False)

        # Cache must reflect latest snapshot
        cache2 = get_existing_player_cache(players_path)
        assert cache2[1001]["current_team_id"] == 75

        # Parquet file must contain both snapshots (for SCD Type 2 modeling)
        table = pq.read_table(players_path)
        assert len(table) == 2

    def test_extract_candidates_resolves_latest_team_id_for_transfer_detection(self, temp_bronze_dir: Path):
        """extract_candidates_from_bronze must join matches.parquet to resolve team_id and catch transfers."""
        from src.ingest.player_enricher import PlayerEnricher

        m1 = MatchMetadata(
            match_id=901,
            season_id=28,
            league_id=61,
            match_date=date(2026, 9, 10),
            home_team_id=50,
            home_team_name="Club A",
            away_team_id=60,
            away_team_name="Club B",
        )
        a1 = PlayerAppearance(
            match_id=901,
            player_id=1001,
            team_side="home",
            team_name="Club A",
            player_name="Test Player",
            is_starter=True,
            season_id=28,
            league_id=61,
        )
        m2 = MatchMetadata(
            match_id=902,
            season_id=28,
            league_id=61,
            match_date=date(2026, 10, 10),
            home_team_id=70,
            home_team_name="Club C",
            away_team_id=75,
            away_team_name="Club D",
        )
        a2 = PlayerAppearance(
            match_id=902,
            player_id=1001,
            team_side="away",
            team_name="Club D",
            player_name="Test Player",
            is_starter=True,
            season_id=28,
            league_id=61,
        )
        write_matches_and_appearances(temp_bronze_dir, 28, 61, [m1, m2], [a1, a2], sync_r2=False)

        enricher = PlayerEnricher(bronze_dir=temp_bronze_dir, sync_r2=False)
        candidates = enricher.extract_candidates_from_bronze(season_id=28)
        assert len(candidates) == 1
        assert candidates[0]["player_id"] == 1001
        assert candidates[0]["team_id"] == 75
        assert candidates[0]["team_name"] == "Club D"

        needed = filter_players_needing_enrichment(
            candidates,
            existing_cache={1001: {"current_team_id": 50, "birth_date": date(2005, 1, 1)}},
        )
        assert len(needed) == 1
        assert needed[0]["team_id"] == 75


class TestBoxIdResolution:
    """Tests for dynamic LeagueGamesList box ID extraction and fallback."""

    def test_extract_box_id_from_html(self):
        """Extracts box widget ID from rendered games-table or data-forreload attributes."""
        from src.ingest.ifa_crawler import IFACrawler

        html = "<div class='league-table games-table' id='gl_684|28|20|1|-1'></div>"
        assert IFACrawler._extract_box_id_from_html(html, league_id=684, season_id=28) == 20
        assert IFACrawler._extract_box_id_from_html("<html></html>", league_id=684, season_id=28) is None

    def test_build_candidate_box_ids_deduplicates_and_prioritizes(self):
        """Configured and detected box IDs take priority ahead of fallback candidates."""
        from src.ingest.ifa_crawler import IFACrawler

        assert IFACrawler._build_candidate_box_ids(20, 20) == [20, 10, 0]
        assert IFACrawler._build_candidate_box_ids(None, 20) == [20, 10, 0]
        assert IFACrawler._build_candidate_box_ids(None, None) == [10, 20, 0]

    def test_discover_completed_matches_falls_back_to_box_20(self, tmp_path: Path):
        """When box=10 returns empty HtmlData, crawler falls back to box=20 (Liga Gimel South)."""
        import asyncio
        from unittest.mock import AsyncMock, MagicMock
        from src.ingest.ifa_crawler import IFACrawler

        cfg = tmp_path / "leagues.yaml"
        cfg.write_text(
            "default_season_id: 28\nleagues:\n"
            "  - league_id: 684\n    season_id: 28\n    tier: 'Senior Tier 5'\n"
            "    region: 'South'\n    name_en: 'Liga Gimel South'\n    name_he: 'ליגה ג'\n",
            encoding="utf-8",
        )
        crawler = IFACrawler(config_path=cfg, bronze_dir=tmp_path / "bronze", sync_r2=False)

        league_html = "<select class='round-ajax-changer'><option value='1'>1</option></select>"
        empty_xml = "<?xml version='1.0' encoding='utf-8'?><ResponseData><HtmlData /></ResponseData>"
        games_xml = (
            "<?xml version='1.0' encoding='utf-8'?><ResponseData><HtmlData>"
            "&lt;div class='table_row' data-team1='11' data-team2='22'&gt;"
            "&lt;a href='/leagues/games/game/?game_id=1138999'&gt;game&lt;/a&gt;"
            "&lt;div class='game-date'&gt;18/09/2026&lt;/div&gt;"
            "&lt;div class='result'&gt;0 : 11&lt;/div&gt;&lt;/div&gt;"
            "</HtmlData></ResponseData>"
        )

        async def fake_eval(script: str) -> str:
            return games_xml if "box=20" in script else empty_xml

        crawler.fetch_page_content = AsyncMock(return_value=league_html)
        page = MagicMock()
        page.evaluate = AsyncMock(side_effect=fake_eval)

        matches = asyncio.run(crawler.discover_completed_matches(page, season_id=28, league_id=684))
        assert len(matches) == 1
        assert matches[0]["match_id"] == 1138999
        assert matches[0]["league_id"] == 684

    def test_discover_scans_cycle_1_rounds_when_dropdown_shows_cycle_2(self, tmp_path: Path):
        """Multi-cycle leagues whose dropdown starts at round 10 must still scan rounds 1..18."""
        import asyncio
        from unittest.mock import AsyncMock, MagicMock
        from src.ingest.ifa_crawler import IFACrawler

        cfg = tmp_path / "leagues.yaml"
        cfg.write_text(
            "default_season_id: 28\nleagues:\n"
            "  - league_id: 684\n    season_id: 28\n    box_id: 20\n    tier: 'Senior Tier 5'\n"
            "    region: 'South'\n    name_en: 'Liga Gimel South'\n    name_he: 'ליגה ג'\n",
            encoding="utf-8",
        )
        crawler = IFACrawler(config_path=cfg, bronze_dir=tmp_path / "bronze", sync_r2=False)

        league_html = (
            "<select class='round-ajax-changer'>"
            "<option value='10'>10</option><option value='11'>11</option>"
            "<option value='12'>12</option></select>"
        )
        empty_xml = "<?xml version='1.0' encoding='utf-8'?><ResponseData><HtmlData /></ResponseData>"
        round1_xml = (
            "<?xml version='1.0' encoding='utf-8'?><ResponseData><HtmlData>"
            "&lt;div class='table_row' data-team1='11' data-team2='22'&gt;"
            "&lt;a href='/leagues/games/game/?game_id=1138001'&gt;game&lt;/a&gt;"
            "&lt;div class='game-date'&gt;18/09/2026&lt;/div&gt;"
            "&lt;div class='result'&gt;2 - 1&lt;/div&gt;&lt;/div&gt;"
            "</HtmlData></ResponseData>"
        )

        requested_rounds: list[str] = []

        async def fake_eval(script: str) -> str:
            import re
            m = re.search(r"round_id=(\d+)", script)
            if m:
                requested_rounds.append(m.group(1))
                if m.group(1) == "1":
                    return round1_xml
            return empty_xml

        crawler.fetch_page_content = AsyncMock(return_value=league_html)
        page = MagicMock()
        page.evaluate = AsyncMock(side_effect=fake_eval)

        matches = asyncio.run(crawler.discover_completed_matches(page, season_id=28, league_id=684, box_id=20))
        assert "1" in requested_rounds
        assert "12" in requested_rounds
        assert [m["match_id"] for m in matches] == [1138001]
