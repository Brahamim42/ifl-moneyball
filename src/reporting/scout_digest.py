"""Automated scouting reporting layer for il-scout-engine.

Connects to DuckDB/MotherDuck Gold layer, queries top breakout prospects,
generates deterministic, strictly grounded 2-sentence English scouting notes,
and renders:
1. output/sunday_digest.html (Responsive English LTR report with <bdi> name safety)
2. output/whatsapp_digest.txt (Clean English WhatsApp/Telegram markdown summary)
3. output/sunday_digest.pdf (Optional PDF via weasyprint or Playwright Chromium)
"""

import argparse
from datetime import datetime, timezone
import logging
import os
from pathlib import Path
import sys
from typing import Any, Optional

# Ensure repository root is on sys.path
_REPO_ROOT = Path(__file__).resolve().parent.parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

import duckdb
from jinja2 import Environment, FileSystemLoader

from src.reporting.scout_notes import (
    SCOUT_TAG_META,
    format_badge_labels,
    generate_grounded_blurb,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("scout_digest")

DEFAULT_DB_PATH = "data/silver/scout_warehouse.duckdb"
DEFAULT_OUTPUT_DIR = "output"
DEFAULT_TEMPLATE_PATH = "templates/sunday_digest.html"

REGION_LABELS = {
    "all": "All Regions",
    "north": "North Region",
    "south": "South Region",
}


def get_duckdb_connection(
    db_path: Optional[str] = None,
    motherduck: bool = False,
    read_only: bool = True,
) -> duckdb.DuckDBPyConnection:
    """Connect to local DuckDB or cloud MotherDuck Gold warehouse."""
    motherduck_token = os.getenv("MOTHERDUCK_TOKEN")
    use_motherduck = motherduck or bool(motherduck_token and os.getenv("DBT_TARGET") == "prod")

    if use_motherduck:
        md_database = os.getenv("MOTHERDUCK_DATABASE", "md:il_scout_engine")
        logger.info(f"Connecting to MotherDuck database: {md_database}")
        connect_str = md_database
        if motherduck_token and "motherduck_token=" not in connect_str:
            con = duckdb.connect(connect_str)
            con.execute(f"SET motherduck_token='{motherduck_token}'")
            return con
        return duckdb.connect(connect_str)

    target_path = db_path or os.getenv("DUCKDB_PATH", DEFAULT_DB_PATH)
    path_obj = Path(target_path)
    if not path_obj.is_absolute():
        path_obj = _REPO_ROOT / path_obj

    if not path_obj.exists():
        logger.warning(f"DuckDB file not found at {path_obj}, connecting in-memory or creating new")

    logger.info(f"Connecting to DuckDB: {path_obj}")
    try:
        return duckdb.connect(str(path_obj), read_only=read_only and path_obj.exists())
    except Exception as e:
        err_msg = str(e)
        if "version number" in err_msg or "newer version" in err_msg or "older version" in err_msg:
            raise RuntimeError(
                f"\n{'='*70}\n"
                f"[DuckDB Version Mismatch]\n"
                f"Your active Python environment is using DuckDB {duckdb.__version__},\n"
                f"but the warehouse database at '{path_obj}' was created with a different DuckDB version.\n\n"
                f"Fix: Run using the repository's virtual environment:\n"
                f"  .\\.venv\\Scripts\\python.exe src/reporting/scout_digest.py --region All\n"
                f"{'='*70}"
            ) from e
        raise


def fetch_top_prospects(
    con: duckdb.DuckDBPyConnection,
    region: str = "All",
    limit: int = 15,
) -> list[dict[str, Any]]:
    """Query top breakout prospects from mart_breakout_prospects with region filtering."""
    region_filter = region.strip().lower()
    has_region_filter = region_filter != "all"

    tables = [row[0] for row in con.execute("SHOW TABLES").fetchall()]
    has_dim_leagues = "dim_leagues" in tables

    if has_dim_leagues:
        base_query = """
            SELECT
                p.prospect_key,
                p.player_id,
                p.season_id,
                p.league_id,
                p.player_name,
                p.team_id,
                p.team_name,
                COALESCE(l.league_name_en, p.league_name_en) AS league_name_en,
                p.tier,
                p.category,
                p.birth_date,
                p.age,
                p.is_u21,
                p.is_u23,
                p.appearances,
                p.starts,
                p.sub_appearances,
                p.minutes_played,
                p.goals,
                p.npg_per_90,
                p.total_team_goals,
                p.team_goal_share_pct,
                p.rolling_avg_minutes_5,
                p.rolling_minutes_5,
                p.rolling_goals_5,
                p.rolling_npg_per_90,
                p.league_z_score,
                p.goal_share_z_score,
                p.is_u21_ironman,
                p.is_sudden_role_breakout,
                p.is_youth_senior_callup,
                p.breakout_index,
                COALESCE(l.region, 'Unknown') AS region
            FROM mart_breakout_prospects p
            LEFT JOIN dim_leagues l ON p.league_id = l.league_id
        """
        if has_region_filter:
            query = (
                base_query
                + " WHERE LOWER(COALESCE(l.region, '')) = ?"
                + " ORDER BY p.breakout_index DESC, p.minutes_played DESC, p.goals DESC LIMIT ?"
            )
            cursor = con.execute(query, [region_filter, limit])
        else:
            query = (
                base_query
                + " ORDER BY p.breakout_index DESC, p.minutes_played DESC, p.goals DESC LIMIT ?"
            )
            cursor = con.execute(query, [limit])
    else:
        query = (
            "SELECT * FROM mart_breakout_prospects"
            " ORDER BY breakout_index DESC, minutes_played DESC, goals DESC LIMIT ?"
        )
        cursor = con.execute(query, [limit])

    columns = [desc[0] for desc in cursor.description]
    rows = cursor.fetchall()

    prospects: list[dict[str, Any]] = []
    for rank, row in enumerate(rows, start=1):
        player = dict(zip(columns, row))
        player["rank"] = rank

        player["breakout_index"] = float(round(player.get("breakout_index") or 0.0, 1))
        player["npg_per_90"] = float(round(player.get("npg_per_90") or 0.0, 2))
        player["team_goal_share_pct"] = float(round(player.get("team_goal_share_pct") or 0.0, 1))
        player["league_z_score"] = float(round(player.get("league_z_score") or 0.0, 2))
        player["rolling_npg_per_90"] = float(round(player.get("rolling_npg_per_90") or 0.0, 2))
        player["rolling_goals_5"] = int(player.get("rolling_goals_5") or 0)
        player["minutes_played"] = int(player.get("minutes_played") or 0)
        player["appearances"] = int(player.get("appearances") or 0)
        player["starts"] = int(player.get("starts") or 0)
        player["sub_appearances"] = int(player.get("sub_appearances") or 0)
        player["goals"] = int(player.get("goals") or 0)
        player["region"] = player.get("region") or "Unknown"
        player["league_name_en"] = player.get("league_name_en") or "Israeli Division"
        player["badges_list"] = format_badge_labels(player)

        prospects.append(player)

    logger.info(f"Retrieved {len(prospects)} breakout prospects (region={region}, limit={limit})")
    return prospects


def generate_scouting_blurbs(players: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Populate strictly grounded 2-sentence English scouting notes on each player record."""
    if not players:
        return players

    logger.info(f"Generating grounded English scouting notes for {len(players)} players...")
    for p in players:
        p["scout_note"] = generate_grounded_blurb(p)
        # Retain ai_blurb alias for backward compatibility with any external template
        p["ai_blurb"] = p["scout_note"]

    return players


def render_html_digest(
    prospects: list[dict[str, Any]],
    region: str = "All",
    template_path: str = DEFAULT_TEMPLATE_PATH,
    output_path: str = "output/sunday_digest.html",
) -> str:
    """Render the Jinja2 English LTR template to an HTML report file."""
    tmpl_file = Path(template_path)
    if not tmpl_file.is_absolute():
        tmpl_file = _REPO_ROOT / tmpl_file

    env = Environment(
        loader=FileSystemLoader(str(tmpl_file.parent)),
        autoescape=True,
    )
    template = env.get_template(tmpl_file.name)

    region_lower = region.strip().lower()
    region_label = REGION_LABELS.get(region_lower, f"{region.title()} Region")

    avg_breakout = (
        round(sum(p.get("breakout_index", 0.0) for p in prospects) / len(prospects), 1)
        if prospects
        else 0.0
    )
    top_scorer = max(prospects, key=lambda x: x.get("goals", 0)) if prospects else None
    ironman_count = sum(1 for p in prospects if p.get("is_u21_ironman"))

    metadata = {
        "region_filter": region,
        "region_label": region_label,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "total_prospects": len(prospects),
        "avg_breakout_index": avg_breakout,
        "top_scorer_name": top_scorer.get("player_name", "-") if top_scorer else "-",
        "top_scorer_goals": top_scorer.get("goals", 0) if top_scorer else 0,
        "ironman_count": ironman_count,
        "tag_legend": SCOUT_TAG_META,
    }

    rendered_html = template.render(
        prospects=prospects,
        metadata=metadata,
    )

    out_file = Path(output_path)
    if not out_file.is_absolute():
        out_file = _REPO_ROOT / out_file
    out_file.parent.mkdir(parents=True, exist_ok=True)
    out_file.write_text(rendered_html, encoding="utf-8")

    logger.info(f"Rendered English LTR HTML scouting digest to: {out_file}")
    return rendered_html


def export_whatsapp_digest(
    prospects: list[dict[str, Any]],
    region: str = "All",
    output_path: str = "output/whatsapp_digest.txt",
) -> str:
    """Export clean English WhatsApp/Telegram markdown text summary."""
    region_lower = region.strip().lower()
    region_label = REGION_LABELS.get(region_lower, f"{region.title()} Region")
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    lines = [
        "⚽ *Weekly Scouting Digest | IL-Scout-Engine*",
        f"📅 *Date:* {now_str} | *Scope:* {region_label}",
        f"🎯 *Top {len(prospects)} Breakout Prospects (U21 / U23)*",
        "━━━━━━━━━━━━━━━━━━━━━━━━━━",
        "",
    ]

    for p in prospects:
        rank = p.get("rank", 1)
        name = p.get("player_name", "Player")
        raw_age = p.get("age")
        age_str = f" (age {raw_age})" if raw_age is not None else ""
        team = p.get("team_name", "Club")
        league = p.get("league_name_en", "League")
        reg = p.get("region", "")
        score = p.get("breakout_index", 0.0)
        goals = p.get("goals", 0)
        mins = p.get("minutes_played", 0)
        npg = p.get("npg_per_90", 0.0)
        share = p.get("team_goal_share_pct", 0.0)
        r_goals = p.get("rolling_goals_5", 0)
        r_npg = p.get("rolling_npg_per_90", 0.0)
        z_score = p.get("league_z_score", 0.0)
        note = p.get("scout_note") or p.get("ai_blurb", "")
        badges = p.get("badges_list", [])

        goals_word = "goal" if goals == 1 else "goals"
        r_goals_word = "goal" if r_goals == 1 else "goals"
        lines.append(f"*{rank}. {name}*{age_str} | *{team}*")
        lines.append(f"🏆 *League:* {league} ({reg})")
        lines.append(f"🔥 *Breakout Index:* *{score:.1f}*")
        lines.append(f"📊 *Stats:* {goals} {goals_word} in {mins}' ({npg:.2f}/90) | {share:.1f}% team goal share")
        lines.append(f"⚡ *Last 5 Form:* {r_goals} {r_goals_word} ({r_npg:.2f}/90) | Z-Score: {z_score:+.2f}")

        if badges:
            lines.append(f"🏷️ *Tags:* {' | '.join(badges)}")

        lines.append("📋 *Analytical Scout Note:*")
        lines.append(note)
        lines.append("")
        lines.append("━━━━━━━━━━━━━━━━━━━━━━━━━━")
        lines.append("")

    lines.append("📌 *Auto-generated from the Gold layer of il-scout-engine.*")

    digest_text = "\n".join(lines)

    out_file = Path(output_path)
    if not out_file.is_absolute():
        out_file = _REPO_ROOT / out_file
    out_file.parent.mkdir(parents=True, exist_ok=True)
    out_file.write_text(digest_text, encoding="utf-8")

    logger.info(f"Exported English WhatsApp digest to: {out_file}")
    return digest_text


def _generate_pdf_playwright(
    html_content: str,
    out_file: Path,
    html_file_path: Optional[str] = None,
) -> bool:
    """Internal helper to render PDF with Playwright Chromium."""
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True, timeout=5000)
        page = browser.new_page()
        if html_file_path and Path(html_file_path).exists():
            file_url = Path(html_file_path).resolve().as_uri()
            page.goto(file_url, wait_until="load", timeout=5000)
        else:
            page.set_content(html_content, wait_until="load", timeout=5000)
        page.pdf(path=str(out_file), format="A4", print_background=True)
        browser.close()
    return True


def export_pdf_digest(
    html_content: str,
    output_path: str = "output/sunday_digest.pdf",
    html_file_path: Optional[str] = None,
    timeout_seconds: float = 5.0,
) -> bool:
    """Export PDF via weasyprint or Playwright Chromium (optional, fail-safe)."""
    out_file = Path(output_path)
    if not out_file.is_absolute():
        out_file = _REPO_ROOT / out_file
    out_file.parent.mkdir(parents=True, exist_ok=True)

    try:
        from weasyprint import HTML  # type: ignore

        logger.info("Generating PDF with weasyprint...")
        HTML(string=html_content).write_pdf(str(out_file))
        logger.info(f"PDF successfully generated via weasyprint: {out_file}")
        return True
    except ImportError:
        logger.debug("weasyprint not installed, attempting Playwright Chromium fallback")
    except Exception as e:
        logger.warning(f"weasyprint PDF generation failed: {e}. Trying Playwright Chromium.")

    try:
        import concurrent.futures

        logger.info(f"Attempting PDF generation via Playwright Chromium (timeout={timeout_seconds}s)...")
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(
                _generate_pdf_playwright, html_content, out_file, html_file_path
            )
            future.result(timeout=timeout_seconds)
            logger.info(f"PDF successfully generated via Playwright Chromium: {out_file}")
            return True
    except ImportError:
        logger.debug("Playwright not installed, skipping PDF generation")
    except TimeoutError:
        logger.warning("Playwright Chromium PDF generation timed out. Skipping.")
    except Exception as e:
        logger.warning(f"Playwright Chromium PDF generation skipped or failed: {e}")

    logger.info("Optional PDF generation skipped (neither weasyprint nor Playwright Chromium available).")
    return False


def run_digest(
    region: str = "All",
    limit: int = 15,
    db_path: Optional[str] = None,
    motherduck: bool = False,
    output_dir: str = DEFAULT_OUTPUT_DIR,
    template_path: str = DEFAULT_TEMPLATE_PATH,
    generate_pdf: bool = False,
) -> dict[str, Any]:
    """Orchestrate end-to-end scout digest pipeline."""
    out_dir = Path(output_dir)
    if not out_dir.is_absolute():
        out_dir = _REPO_ROOT / out_dir
    out_dir.mkdir(parents=True, exist_ok=True)

    html_path = out_dir / "sunday_digest.html"
    whatsapp_path = out_dir / "whatsapp_digest.txt"
    pdf_path = out_dir / "sunday_digest.pdf"

    con = get_duckdb_connection(db_path=db_path, motherduck=motherduck, read_only=True)
    try:
        prospects = fetch_top_prospects(con=con, region=region, limit=limit)
    finally:
        con.close()

    prospects = generate_scouting_blurbs(players=prospects)

    html_content = render_html_digest(
        prospects=prospects,
        region=region,
        template_path=template_path,
        output_path=str(html_path),
    )

    export_whatsapp_digest(
        prospects=prospects,
        region=region,
        output_path=str(whatsapp_path),
    )

    pdf_generated = False
    if generate_pdf:
        pdf_generated = export_pdf_digest(
            html_content=html_content,
            output_path=str(pdf_path),
            html_file_path=str(html_path),
        )

    return {
        "region": region,
        "prospects_count": len(prospects),
        "html_path": str(html_path),
        "whatsapp_path": str(whatsapp_path),
        "pdf_path": str(pdf_path) if pdf_generated else None,
        "prospects": prospects,
    }


def _ensure_utf8_stdio() -> None:
    """Ensure stdout/stderr use UTF-8 on Windows to avoid cp1252 UnicodeEncodeError."""
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass


def main() -> None:
    """CLI entrypoint for scout digest generation."""
    _ensure_utf8_stdio()
    parser = argparse.ArgumentParser(
        description="Israeli Football Scouting Digest: Top Breakout Prospects"
    )
    parser.add_argument(
        "--region",
        type=str,
        default="All",
        choices=["All", "North", "South", "all", "north", "south"],
        help="Filter prospects by league region (All, North, South)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=15,
        help="Number of top prospects to evaluate (default: 15)",
    )
    parser.add_argument(
        "--db-path",
        type=str,
        default=DEFAULT_DB_PATH,
        help=f"Path to DuckDB warehouse file (default: {DEFAULT_DB_PATH})",
    )
    parser.add_argument(
        "--motherduck",
        action="store_true",
        help="Connect to cloud MotherDuck database instead of local file",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Output directory for generated reports (default: {DEFAULT_OUTPUT_DIR})",
    )
    parser.add_argument(
        "--template-path",
        type=str,
        default=DEFAULT_TEMPLATE_PATH,
        help=f"Path to Jinja2 HTML template (default: {DEFAULT_TEMPLATE_PATH})",
    )
    parser.add_argument(
        "--pdf",
        action="store_true",
        default=False,
        help="Attempt optional PDF generation via weasyprint or Chromium",
    )

    args = parser.parse_args()

    result = run_digest(
        region=args.region,
        limit=args.limit,
        db_path=args.db_path,
        motherduck=args.motherduck,
        output_dir=args.output_dir,
        template_path=args.template_path,
        generate_pdf=args.pdf,
    )

    print("\n" + "=" * 60)
    print("🏆 Scout Digest Generated Successfully!")
    print(f"📍 Region: {result['region']}")
    print(f"👥 Prospects Evaluated: {result['prospects_count']}")
    print(f"📄 HTML Report: {result['html_path']}")
    print(f"📱 WhatsApp Summary: {result['whatsapp_path']}")
    if result["pdf_path"]:
        print(f"📑 PDF Report: {result['pdf_path']}")
    print("=" * 60 + "\n")


if __name__ == "__main__":
    main()
