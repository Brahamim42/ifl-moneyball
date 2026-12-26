"""Dark Studio English LTR styling, Plotly theme defaults, and HTML card builders."""

from html import escape
from typing import Any

from src.reporting.scout_notes import SCOUT_TAG_META

LINEAGE_DOCS_URL = "https://brahamim42.github.io/ifl-moneyball/"

TIER_COLORS = {
    "Senior Tier 3": "#38bdf8",
    "Senior Tier 4": "#34d399",
    "Senior Tier 5": "#fb7185",
    "U19 Tier 2": "#a78bfa",
}

TAG_COLORS = {
    "U21 Ironman": "#10b981",
    "Sudden Role Breakout": "#f59e0b",
    "Youth-to-Senior Call-Up": "#8b5cf6",
    "Production Watchlist": "#64748b",
}

PLOTLY_LAYOUT_BASE: dict[str, Any] = {
    "paper_bgcolor": "rgba(0,0,0,0)",
    "plot_bgcolor": "rgba(15, 23, 42, 0.65)",
    "font": {"family": "Inter, system-ui, sans-serif", "color": "#e2e8f0", "size": 12},
}

LTR_CSS = """
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800;900&family=JetBrains+Mono:wght@500;700&display=swap');

/* Global English LTR Typography */
html, body, [class*="css"], .stApp {
    font-family: 'Inter', system-ui, -apple-system, sans-serif !important;
    direction: ltr;
    text-align: left;
}

.stApp {
    background: radial-gradient(circle at top left, rgba(30, 58, 138, 0.22) 0%, #090d16 42%);
}

bdi {
    unicode-bidi: isolate;
}

.mono {
    font-family: 'JetBrains Mono', monospace !important;
}

/* Sidebar */
[data-testid="stSidebar"] {
    background-color: #0b1120;
    border-right: 1px solid rgba(59, 130, 246, 0.22);
    direction: ltr;
    text-align: left;
}

.source-pill {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    font-size: 0.78rem;
    font-weight: 600;
    padding: 5px 10px;
    border-radius: 9999px;
    background: rgba(16, 185, 129, 0.12);
    border: 1px solid rgba(16, 185, 129, 0.35);
    color: #34d399;
    margin-bottom: 6px;
}

/* KPI Metric Cards */
[data-testid="stMetric"] {
    background: linear-gradient(145deg, rgba(23, 32, 51, 0.92) 0%, rgba(15, 23, 42, 0.98) 100%);
    border: 1px solid rgba(59, 130, 246, 0.26);
    border-radius: 12px;
    padding: 15px 18px;
    box-shadow: 0 6px 18px rgba(0, 0, 0, 0.28);
    transition: transform 0.18s ease, border-color 0.18s ease;
}

[data-testid="stMetric"]:hover {
    transform: translateY(-2px);
    border-color: rgba(56, 189, 248, 0.55);
}

[data-testid="stMetricLabel"] {
    font-size: 0.8rem !important;
    font-weight: 600 !important;
    letter-spacing: 0.02em;
    color: #94a3b8 !important;
    text-transform: uppercase;
}

[data-testid="stMetricValue"] {
    color: #38bdf8 !important;
    font-size: 1.65rem !important;
    font-weight: 800 !important;
}

/* Navigation Tabs */
.stTabs [data-baseweb="tab-list"] {
    gap: 6px;
    border-bottom: 1px solid rgba(51, 65, 85, 0.75);
    margin-bottom: 22px;
    flex-wrap: wrap;
}

.stTabs [data-baseweb="tab"] {
    font-weight: 600 !important;
    font-size: 0.94rem !important;
    padding: 10px 18px !important;
    background-color: transparent !important;
    color: #94a3b8 !important;
    border-radius: 8px 8px 0 0 !important;
    border: 1px solid transparent !important;
    transition: all 0.18s ease;
}

.stTabs [data-baseweb="tab"]:hover {
    color: #e2e8f0 !important;
    background-color: rgba(30, 41, 59, 0.45) !important;
}

.stTabs [aria-selected="true"] {
    background: linear-gradient(180deg, rgba(37, 99, 235, 0.2) 0%, rgba(15, 23, 42, 0.55) 100%) !important;
    color: #38bdf8 !important;
    border-bottom: 3px solid #2563eb !important;
}

/* Hero Banner */
.hero-header {
    background: linear-gradient(135deg, rgba(23, 37, 84, 0.72) 0%, rgba(15, 23, 42, 0.96) 100%);
    border: 1px solid rgba(59, 130, 246, 0.35);
    border-left: 5px solid #3b82f6;
    border-radius: 16px;
    padding: 22px 26px;
    margin-bottom: 22px;
    box-shadow: 0 10px 28px rgba(0, 0, 0, 0.36);
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: center;
    gap: 16px;
}

.hero-pills {
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
}

.hero-pill {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    padding: 5px 12px;
    border-radius: 9999px;
    font-size: 0.8rem;
    font-weight: 600;
    background: rgba(15, 23, 42, 0.82);
    border: 1px solid rgba(71, 85, 105, 0.7);
    color: #e2e8f0;
}

.hero-pill-accent {
    background: rgba(56, 189, 248, 0.14);
    border-color: rgba(56, 189, 248, 0.42);
    color: #38bdf8;
}

/* Profile & Info Cards */
.profile-card {
    background: linear-gradient(135deg, rgba(17, 24, 39, 0.92) 0%, rgba(15, 23, 42, 0.98) 100%);
    border: 1px solid rgba(59, 130, 246, 0.3);
    border-radius: 14px;
    padding: 20px 22px;
    margin-bottom: 16px;
}

.scout-note-card {
    background: linear-gradient(135deg, rgba(30, 41, 59, 0.6) 0%, rgba(15, 23, 42, 0.88) 100%);
    border: 1px solid rgba(51, 65, 85, 0.75);
    border-left: 4px solid #38bdf8;
    border-radius: 10px;
    padding: 13px 16px;
    margin-bottom: 18px;
}

.scout-note-label {
    font-size: 0.74rem;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: #38bdf8;
    margin-bottom: 4px;
}

.scout-note-body {
    color: #e2e8f0;
    font-size: 0.94rem;
    line-height: 1.58;
}

/* Semantic Pill Badges */
.badge-tag {
    display: inline-flex;
    align-items: center;
    gap: 4px;
    padding: 3px 10px;
    border-radius: 9999px;
    font-size: 0.76rem;
    font-weight: 700;
    margin-right: 6px;
    margin-bottom: 4px;
}

.badge-ironman {
    background-color: rgba(16, 185, 129, 0.16);
    color: #34d399;
    border: 1px solid rgba(16, 185, 129, 0.38);
}

.badge-breakout {
    background-color: rgba(245, 158, 11, 0.16);
    color: #fbbf24;
    border: 1px solid rgba(245, 158, 11, 0.38);
}

.badge-callup {
    background-color: rgba(139, 92, 246, 0.16);
    color: #a78bfa;
    border: 1px solid rgba(139, 92, 246, 0.38);
}

.badge-active {
    background-color: rgba(34, 197, 94, 0.16);
    color: #4ade80;
    border: 1px solid rgba(34, 197, 94, 0.38);
}

.badge-history {
    background-color: rgba(148, 163, 184, 0.16);
    color: #cbd5e1;
    border: 1px solid rgba(148, 163, 184, 0.38);
}

.legend-card {
    background: rgba(15, 23, 42, 0.72);
    border: 1px solid rgba(51, 65, 85, 0.75);
    border-radius: 10px;
    padding: 14px 18px;
    margin-top: 10px;
    margin-bottom: 14px;
    font-size: 0.88rem;
    color: #cbd5e1;
    line-height: 1.7;
}

/* SCD2 Transfer Timeline Cards */
.timeline-card {
    background: rgba(23, 32, 51, 0.72);
    border: 1px solid rgba(51, 65, 85, 0.65);
    border-left: 4px solid #3b82f6;
    border-radius: 0 10px 10px 0;
    padding: 13px 18px;
    margin-bottom: 10px;
}

.timeline-card-active {
    border-left-color: #10b981;
}

/* Download Buttons */
.stDownloadButton button {
    background: linear-gradient(135deg, #2563eb 0%, #1d4ed8 100%) !important;
    color: #ffffff !important;
    font-weight: 600 !important;
    border-radius: 8px !important;
    border: none !important;
    padding: 9px 18px !important;
}

.stDownloadButton button:hover {
    background: linear-gradient(135deg, #1d4ed8 0%, #1e40af 100%) !important;
    box-shadow: 0 4px 14px rgba(37, 99, 235, 0.38) !important;
}

/* Clean dataframe numbers */
[data-testid="stDataFrame"] {
    direction: ltr !important;
}
</style>
"""


def bdi(text: Any) -> str:
    """Safely isolate bidirectional text (Hebrew club/player names) inside English HTML."""
    raw = "" if text is None else str(text)
    return f"<bdi>{escape(raw)}</bdi>"


def render_hero_header(
    total_matches: int,
    total_players: int,
    latest_match_date: str | None,
    active_leagues_count: int,
) -> str:
    """Render top hero header banner HTML with live warehouse metadata pills."""
    latest_pill = f"📅 Latest Match: {escape(latest_match_date)}" if latest_match_date else "📅 Latest Match: N/A"
    return f"""
    <div class="hero-header">
        <div>
            <h1 style="margin: 0; color: #f8fafc; font-size: 2rem; font-weight: 800; letter-spacing: -0.02em;">
                ⚽ IL Scout Engine
            </h1>
            <p style="margin: 6px 0 0 0; color: #94a3b8; font-size: 0.98rem;">
                Israeli Lower-League &amp; Youth Football Scouting Lakehouse &bull; Kimball Star Schema + SCD Type 2 + dbt
            </p>
        </div>
        <div class="hero-pills">
            <span class="hero-pill hero-pill-accent">🏟️ {total_matches:,} Matches</span>
            <span class="hero-pill">👥 {total_players:,} Players</span>
            <span class="hero-pill">🏆 {active_leagues_count} Divisions</span>
            <span class="hero-pill">{latest_pill}</span>
        </div>
    </div>
    """


def render_badges_html(row: dict[str, Any]) -> str:
    """Build semantic pill badge HTML for active scouting tags."""
    parts: list[str] = []
    for meta in SCOUT_TAG_META:
        if row.get(meta["column"]):
            parts.append(
                f'<span class="badge-tag {meta["badge_class"]}">'
                f'{meta["icon"]} {escape(meta["label"])}'
                f"</span>"
            )
    return "".join(parts)


def render_player_profile_card(
    player_name: str,
    team_display: str,
    league_display: str,
    age_display: str,
    birth_date_display: str,
    badges_html: str,
    player_id: int | None = None,
    season_id: int = 28,
) -> str:
    """Render player profile header card with isolated Hebrew name rendering and IFA link."""
    id_suffix = f" &bull; IFA ID: <span class='mono'>{player_id}</span>" if player_id is not None else ""
    ifa_link_html = (
        f'<a href="https://www.football.org.il/players/player/?player_id={player_id}&season_id={season_id}" '
        'target="_blank" style="display:inline-flex;align-items:center;gap:5px;margin-top:8px;'
        'padding:4px 10px;border-radius:8px;font-size:0.78rem;font-weight:600;'
        'background:rgba(59,130,246,0.16);border:1px solid rgba(59,130,246,0.42);'
        'color:#60a5fa;text-decoration:none;">Official IFA Profile &#8599;</a>'
        if player_id is not None
        else ""
    )
    return f"""
    <div class="profile-card">
        <div style="display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px;">
            <div>
                <h2 style="margin: 0; color: #f8fafc; font-size: 1.65rem; font-weight: 800;">{bdi(player_name)}</h2>
                <div style="color: #94a3b8; font-size: 0.94rem; margin-top: 5px;">
                    Club: <b style="color: #e2e8f0;">{bdi(team_display)}</b> &bull;
                    League: <b style="color: #e2e8f0;">{escape(league_display)}</b> &bull;
                    Age: <b style="color: #e2e8f0;">{escape(age_display)}</b>
                    (Born {escape(birth_date_display)}){id_suffix}
                </div>
                {ifa_link_html}
            </div>
            <div>{badges_html}</div>
        </div>
    </div>
    """


def render_scout_note_card(note: str, title: str = "Data-Grounded Analytical Scout Note") -> str:
    """Render left-accented grounded scouting note callout."""
    return f"""
    <div class="scout-note-card">
        <div class="scout-note-label">📋 {escape(title)}</div>
        <div class="scout-note-body">{bdi(note)}</div>
    </div>
    """


def render_tag_legend() -> str:
    """Render English scouting tags legend derived from shared SCOUT_TAG_META."""
    rows = [
        f'<div><span class="badge-tag {m["badge_class"]}">{m["icon"]} {escape(m["label"])}</span> '
        f'{escape(m["description"])}</div>'
        for m in SCOUT_TAG_META
    ]
    return (
        '<div class="legend-card">'
        '<div style="font-weight: 700; color: #f8fafc; margin-bottom: 6px;">🏷️ Scouting Tag Definitions</div>'
        + "".join(rows)
        + "</div>"
    )


def render_timeline_card(
    team_name: str,
    league_name: str,
    valid_from: str,
    valid_to: str,
    is_current: bool,
) -> str:
    """Render a single SCD Type 2 club stint card."""
    card_cls = "timeline-card timeline-card-active" if is_current else "timeline-card"
    badge_cls = "badge-active" if is_current else "badge-history"
    status_text = "Active Club" if is_current else "Previous Club"
    return f"""
    <div class="{card_cls}">
        <div style="display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 8px;">
            <div>
                <b style="font-size: 1.08rem; color: #f8fafc;">{bdi(team_name)}</b>
                <span style="color: #94a3b8; font-size: 0.88rem; margin-left: 10px;">{escape(league_name)}</span>
            </div>
            <span class="badge-tag {badge_cls}">{status_text}</span>
        </div>
        <div style="color: #64748b; font-size: 0.8rem; margin-top: 5px;">
            Valid Window: <b class="mono" style="color: #94a3b8;">{escape(valid_from)}</b> &rarr;
            <b class="mono" style="color: #94a3b8;">{escape(valid_to)}</b>
        </div>
    </div>
    """
