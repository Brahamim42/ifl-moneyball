"""
IL Scout Engine — Israeli Lower-League & Youth Football Scouting Lakehouse
===========================================================================
A modular, English LTR Dark Studio Streamlit application connected to
DuckDB / MotherDuck / GitHub Live warehouse snapshots.

Tabs:
1. Breakout Radar (KPIs, Scout Quadrant Matrix, Leaderboard, Watchlist & Exports)
2. Player Deep-Dive (Match Logs, Rolling Form, 6-Axis Radar, SCD2 Transfer Timeline)
3. Head-to-Head Comparison (Dual Percentile Radar, Metric Table, Cumulative Trajectory)
4. League & Transfer Intel (8-Division Benchmarks, Top U21 Clubs, SCD2 Transfer Feed)
5. Pipeline & Warehouse Health (dbt Quality Tests, ETL History, Warehouse Inventory)
"""

from datetime import datetime
from typing import Any, Optional

import pandas as pd
import streamlit as st

from src.dashboard.charts import (
    build_club_youth_chart,
    build_etl_throughput_chart,
    build_h2h_cumulative_chart,
    build_match_history_chart,
    build_percentile_radar,
    build_scout_quadrant_chart,
)
from src.dashboard.data_loader import (
    get_db_connection,
    load_club_youth_pipeline,
    load_dbt_test_status,
    load_division_summary,
    load_etl_run_logs,
    load_latest_match_date,
    load_leagues_catalog,
    load_player_match_history,
    load_player_scd2_history,
    load_prospects_data,
    load_scd2_transfer_feed,
    load_warehouse_overview,
    resolve_data_source,
)
from src.dashboard.theme import (
    LINEAGE_DOCS_URL,
    LTR_CSS,
    render_badges_html,
    render_hero_header,
    render_player_profile_card,
    render_scout_note_card,
    render_tag_legend,
    render_timeline_card,
)
from src.reporting.scout_notes import format_badge_labels, generate_grounded_blurb

# -----------------------------------------------------------------------------
# 1. PAGE CONFIG & GLOBAL ENGLISH LTR THEME
# -----------------------------------------------------------------------------
st.set_page_config(
    page_title="IL Scout Engine | Israeli Football Scouting Lakehouse",
    page_icon="⚽",
    layout="wide",
    initial_sidebar_state="expanded",
)
st.markdown(LTR_CSS, unsafe_allow_html=True)

if "shortlist_ids" not in st.session_state:
    st.session_state["shortlist_ids"] = []


# -----------------------------------------------------------------------------
# 2. LOCAL UI HELPERS
# -----------------------------------------------------------------------------
def _format_age(val: Any) -> str:
    return str(int(val)) if pd.notna(val) else "N/A"


def _build_player_options(source_df: pd.DataFrame) -> tuple[dict[str, tuple[int, int]], dict[str, str]]:
    """Build clean English dropdown labels and search haystack indexed by player_id."""
    opts: dict[str, tuple[int, int]] = {}
    searchable: dict[str, str] = {}
    seen: set[int] = set()
    for _, row in source_df.iterrows():
        pid = int(row["player_id"])
        if pid in seen:
            continue
        seen.add(pid)
        lid = int(row["league_id"])
        pname = str(row["player_name"] or "")
        pteam = str(row["team_name"] or "")
        pleague = str(row.get("league_name_en") or "")
        page = _format_age(row.get("age"))
        pindex = round(float(row.get("breakout_index", 0.0)), 1)
        label = f"{pname} ({pteam}, Age {page}) — Index {pindex:.1f}"
        opts[label] = (pid, lid)
        searchable[label] = f"{pname} {pteam} {pleague} {pid}".lower()
    return opts, searchable


def _calc_league_percentiles(
    df_all: pd.DataFrame,
    player_row: pd.Series,
    metrics: list[tuple[str, str]],
) -> tuple[list[str], list[float]]:
    """Compute percentile ranks (0-100) within the player's division."""
    league_df = df_all[df_all["league_id"] == player_row["league_id"]]
    if len(league_df) < 5:
        league_df = df_all
    labels: list[str] = []
    pcts: list[float] = []
    for col, label in metrics:
        labels.append(label)
        if col not in league_df.columns:
            pcts.append(0.0)
            continue
        series = league_df[col].dropna()
        val = float(player_row.get(col) or 0.0)
        pcts.append(round(float((series <= val).mean() * 100.0), 1) if not series.empty else 50.0)
    return labels, pcts


def _build_shortlist_markdown(shortlist_df: pd.DataFrame) -> str:
    """Export shortlisted prospects as a clean English Markdown scouting brief."""
    lines = [
        "# IL Scout Engine — Shortlist Scouting Brief",
        f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M')}",
        f"Shortlisted Players: {len(shortlist_df)}",
        "",
    ]
    for rank, (_, row) in enumerate(shortlist_df.iterrows(), start=1):
        rec = row.to_dict()
        badges = " | ".join(format_badge_labels(rec)) or "None"
        note = generate_grounded_blurb(rec)
        lines.extend([
            f"## {rank}. {rec.get('player_name', 'Player')} (Age {_format_age(rec.get('age'))})",
            f"- **Club / League:** {rec.get('team_name', 'N/A')} — {rec.get('league_name_en', 'N/A')} ({rec.get('region', 'N/A')})",
            f"- **Breakout Index:** {float(rec.get('breakout_index', 0.0)):.1f} / 100",
            f"- **Output:** {int(rec.get('goals', 0))} goals in {int(rec.get('minutes_played', 0))}' ({float(rec.get('npg_per_90', 0.0)):.2f} NPG/90, {float(rec.get('team_goal_share_pct', 0.0)):.1f}% team goal share)",
            f"- **Last 5 Form:** {int(rec.get('rolling_goals_5', 0))} goals ({float(rec.get('rolling_npg_per_90', 0.0)):.2f}/90) | Z-Score: {float(rec.get('league_z_score', 0.0)):+.2f}",
            f"- **Tags:** {badges}",
            f"- **Scout Note:** {note}",
            "",
        ])
    return "\n".join(lines)


def _reset_sidebar_filters() -> None:
    for key in (
        "flt_tiers",
        "flt_region",
        "flt_leagues",
        "flt_clubs",
        "flt_u21",
        "flt_ironman",
        "flt_role_breakout",
        "flt_callup",
        "flt_shortlist_only",
        "flt_age",
        "flt_mins",
        "flt_index",
    ):
        if key in st.session_state:
            del st.session_state[key]


# -----------------------------------------------------------------------------
# 3. SIDEBAR: DATA SOURCE & SCOUTING FILTERS
# -----------------------------------------------------------------------------
SOURCE_MODE_LABELS = {
    "Auto (Recommended)": "auto",
    "Local DuckDB": "local",
    "GitHub Live (main)": "github",
}

with st.sidebar:
    st.markdown("## ⚙️ Scouting Controls")
    selected_source_label = st.selectbox(
        "Data Source Mode",
        options=list(SOURCE_MODE_LABELS.keys()),
        index=0,
        help="Auto uses MotherDuck if configured, GitHub Live on Streamlit Cloud, and Local DuckDB on desktop.",
        key="data_source_mode",
    )
    source_mode = SOURCE_MODE_LABELS[selected_source_label]

active_db_path, live_logs_path, live_health_path, data_version, resolved_label, md_token = resolve_data_source(source_mode)
con, fallback_label = get_db_connection(active_db_path, data_version, md_token)
connection_label = resolved_label if (active_db_path and fallback_label == active_db_path) else fallback_label

df_prospects_all = load_prospects_data(con, data_version)
df_leagues_catalog = load_leagues_catalog(con, data_version)
latest_match_date = load_latest_match_date(con, data_version)
overview = load_warehouse_overview(con, data_version)

with st.sidebar:
    st.markdown(f'<div class="source-pill">🔌 {connection_label}</div>', unsafe_allow_html=True)
    if latest_match_date:
        st.caption(f"Latest matchday in warehouse: **{latest_match_date}**")

    c_ref, c_rst = st.columns(2)
    with c_ref:
        if st.button("🔄 Refresh", use_container_width=True):
            st.cache_data.clear()
            st.cache_resource.clear()
            st.rerun()
    with c_rst:
        st.button("↺ Reset", use_container_width=True, on_click=_reset_sidebar_filters)

    st.markdown("---")

    if not df_prospects_all.empty:
        tiers_source = (
            df_leagues_catalog["tier"].dropna().tolist()
            if not df_leagues_catalog.empty and "tier" in df_leagues_catalog.columns
            else []
        ) + df_prospects_all["tier"].dropna().tolist()
        selected_tiers = st.multiselect(
            "Competition Tier",
            options=sorted({t for t in tiers_source if t}),
            default=[],
            placeholder="All tiers",
            key="flt_tiers",
        )

        regions_source = (
            df_leagues_catalog["region"].dropna().tolist()
            if not df_leagues_catalog.empty and "region" in df_leagues_catalog.columns
            else []
        ) + df_prospects_all["region"].dropna().tolist()
        regions_list = ["All Regions"] + sorted({r for r in regions_source if r and r != "Unknown"})
        selected_region = st.selectbox("Region", options=regions_list, index=0, key="flt_region")

        leagues_source = (
            df_leagues_catalog["league_name_en"].dropna().tolist()
            if not df_leagues_catalog.empty and "league_name_en" in df_leagues_catalog.columns
            else []
        ) + df_prospects_all["league_name_en"].dropna().tolist()
        selected_leagues = st.multiselect(
            "League",
            options=sorted({lg for lg in leagues_source if lg}),
            default=[],
            placeholder="All leagues",
            key="flt_leagues",
        )

        min_age_avail = (
            int(df_prospects_all["age"].dropna().min())
            if not df_prospects_all["age"].dropna().empty
            else 16
        )
        max_age_avail = (
            int(df_prospects_all["age"].dropna().max())
            if not df_prospects_all["age"].dropna().empty
            else 30
        )
        if min_age_avail >= max_age_avail:
            max_age_avail = min_age_avail + 1
        age_range = st.slider(
            "Age Range",
            min_value=min_age_avail,
            max_value=max_age_avail,
            value=(min_age_avail, max_age_avail),
            step=1,
            key="flt_age",
        )

        max_mins_avail = max(int(df_prospects_all["minutes_played"].max()), 90)
        min_minutes = st.slider(
            "Min Minutes Played",
            min_value=0,
            max_value=max_mins_avail,
            value=0,
            step=15,
            key="flt_mins",
        )

        min_breakout = st.slider(
            "Min Breakout Index",
            min_value=0.0,
            max_value=100.0,
            value=0.0,
            step=2.5,
            key="flt_index",
        )

        clubs_list = sorted({str(c) for c in df_prospects_all["team_name"].dropna().tolist() if c})
        selected_clubs = st.multiselect(
            "Club",
            options=clubs_list,
            default=[],
            placeholder="All clubs",
            key="flt_clubs",
        )

        st.markdown("---")
        st.markdown("##### Quick Presets")
        u21_only = st.checkbox("U21 Prospects Only", value=False, key="flt_u21")
        ironman_only = st.checkbox("🛡️ U21 Ironman", value=False, key="flt_ironman")
        role_breakout_only = st.checkbox("⚡ Sudden Role Breakout", value=False, key="flt_role_breakout")
        callup_only = st.checkbox("🚀 Youth-to-Senior Call-Up", value=False, key="flt_callup")
        shortlist_count = len(st.session_state["shortlist_ids"])
        shortlist_only = st.checkbox(
            f"⭐ Shortlist Only ({shortlist_count})",
            value=False,
            disabled=(shortlist_count == 0),
            key="flt_shortlist_only",
        )
    else:
        st.info("Waiting for warehouse data...")
        selected_tiers, selected_leagues, selected_clubs = [], [], []
        selected_region = "All Regions"
        age_range = (16, 30)
        min_minutes, min_breakout = 0, 0.0
        u21_only = ironman_only = role_breakout_only = callup_only = shortlist_only = False

    st.markdown("---")
    st.markdown(
        f"""
        <div style="font-size: 0.78rem; color: #64748b; line-height: 1.55;">
            <b>IL Scout Engine v2.0</b><br/>
            English LTR Analytics Studio<br/>
            <a href="{LINEAGE_DOCS_URL}" target="_blank" style="color: #38bdf8; text-decoration: none;">
                View dbt Lineage Docs &rarr;
            </a>
        </div>
        """,
        unsafe_allow_html=True,
    )


# -----------------------------------------------------------------------------
# 4. APPLY SIDEBAR FILTERS
# -----------------------------------------------------------------------------
df_filtered = df_prospects_all.copy()
if not df_filtered.empty:
    if selected_tiers:
        df_filtered = df_filtered[df_filtered["tier"].isin(selected_tiers)]
    if selected_region != "All Regions":
        df_filtered = df_filtered[df_filtered["region"] == selected_region]
    if selected_leagues:
        df_filtered = df_filtered[df_filtered["league_name_en"].isin(selected_leagues)]
    if "age" in df_filtered.columns:
        df_filtered = df_filtered[
            df_filtered["age"].isna()
            | ((df_filtered["age"] >= age_range[0]) & (df_filtered["age"] <= age_range[1]))
        ]
    df_filtered = df_filtered[df_filtered["minutes_played"] >= min_minutes]
    df_filtered = df_filtered[df_filtered["breakout_index"] >= min_breakout]
    if selected_clubs:
        df_filtered = df_filtered[df_filtered["team_name"].isin(selected_clubs)]
    if u21_only:
        df_filtered = df_filtered[df_filtered["is_u21"] == True]  # noqa: E712
    if ironman_only:
        df_filtered = df_filtered[df_filtered["is_u21_ironman"] == True]  # noqa: E712
    if role_breakout_only:
        df_filtered = df_filtered[df_filtered["is_sudden_role_breakout"] == True]  # noqa: E712
    if callup_only:
        df_filtered = df_filtered[df_filtered["is_youth_senior_callup"] == True]  # noqa: E712
    if shortlist_only and st.session_state["shortlist_ids"]:
        df_filtered = df_filtered[df_filtered["player_id"].isin(st.session_state["shortlist_ids"])]


# -----------------------------------------------------------------------------
# 5. HERO HEADER & 5-TAB NAVIGATION
# -----------------------------------------------------------------------------
active_leagues_count = len(df_leagues_catalog) if not df_leagues_catalog.empty else 8
st.markdown(
    render_hero_header(
        total_matches=overview["matches_count"],
        total_players=overview["players_count"],
        latest_match_date=latest_match_date,
        active_leagues_count=active_leagues_count,
    ),
    unsafe_allow_html=True,
)

tab1, tab2, tab3, tab4, tab5 = st.tabs([
    "🎯 Breakout Radar",
    "🔍 Player Deep-Dive",
    "⚖️ Head-to-Head",
    "🏆 League & Transfer Intel",
    "🩺 Pipeline & Health",
])


# =============================================================================
# TAB 1: BREAKOUT RADAR
# =============================================================================
with tab1:
    st.markdown("### Breakout Radar")
    st.caption(
        "Undervalued U21/U23 prospects ranked by composite Breakout Index (0–100), "
        "combining availability, role surges, Youth-to-Senior call-ups, and scoring efficiency."
    )

    if df_filtered.empty:
        st.warning("No players match your active sidebar filters. Try widening age, minutes, or tag filters.")
    else:
        total_prospects = len(df_filtered)
        top_row = df_filtered.iloc[0]
        top_name = str(top_row["player_name"])
        top_score = float(top_row["breakout_index"])
        avg_age = f"{df_filtered['age'].dropna().mean():.1f}" if not df_filtered["age"].dropna().empty else "N/A"
        total_goals = int(df_filtered["goals"].sum())
        tagged_count = int(
            (
                df_filtered["is_u21_ironman"].fillna(False)
                | df_filtered["is_sudden_role_breakout"].fillna(False)
                | df_filtered["is_youth_senior_callup"].fillna(False)
            ).sum()
        )

        k1, k2, k3, k4, k5 = st.columns(5)
        k1.metric("Matching Prospects", f"{total_prospects:,}")
        k2.metric("Top Breakout Index", f"{top_score:.1f}", delta=top_name)
        k3.metric("Average Age", avg_age)
        k4.metric("Total Goals", f"{total_goals:,}")
        k5.metric("Tagged Breakouts", f"{tagged_count:,}")

        st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)

        # Scout Quadrant Matrix
        qc1, qc2, qc3 = st.columns([1.4, 1.0, 1.0])
        with qc1:
            st.markdown("#### Scout Quadrant Matrix")
        with qc2:
            y_metric_label = st.selectbox(
                "Y-Axis Metric",
                options=["Non-Penalty Goals / 90", "Team Goal Share (%)", "Last 5 Matches NPG / 90"],
                index=0,
                label_visibility="collapsed",
                key="quad_y_metric",
            )
        with qc3:
            color_by_label = st.selectbox(
                "Color By",
                options=["Color: Competition Tier", "Color: Primary Scouting Tag"],
                index=0,
                label_visibility="collapsed",
                key="quad_color_by",
            )

        y_map = {
            "Non-Penalty Goals / 90": "npg_per_90",
            "Team Goal Share (%)": "team_goal_share_pct",
            "Last 5 Matches NPG / 90": "rolling_npg_per_90",
        }
        color_key = "tag" if "Tag" in color_by_label else "tier"
        quad_df = df_filtered.head(350)
        if len(df_filtered) > 350:
            st.caption("Showing top 350 prospects by Breakout Index for smooth interactive rendering.")
        st.plotly_chart(
            build_scout_quadrant_chart(quad_df, y_metric=y_map[y_metric_label], color_by=color_key),
            use_container_width=True,
        )

        # Leaderboard Table
        st.markdown("#### Prospect Leaderboard")
        display_df = df_filtered.copy()
        display_df["tags"] = [
            " ".join(format_badge_labels(rec)) or "—"
            for rec in display_df.to_dict("records")
        ]

        table_cols = [
            "player_name",
            "team_name",
            "league_name_en",
            "age",
            "appearances",
            "minutes_played",
            "goals",
            "npg_per_90",
            "team_goal_share_pct",
            "rolling_npg_per_90",
            "breakout_index",
            "tags",
        ]
        rename_map = {
            "player_name": "Player",
            "team_name": "Club",
            "league_name_en": "League",
            "age": "Age",
            "appearances": "Apps",
            "minutes_played": "Minutes",
            "goals": "Goals",
            "npg_per_90": "NPG / 90",
            "team_goal_share_pct": "Goal Share %",
            "rolling_npg_per_90": "Last 5 NPG/90",
            "breakout_index": "Breakout Index",
            "tags": "Scouting Tags",
        }
        table_data = display_df[table_cols].rename(columns=rename_map)

        st.dataframe(
            table_data,
            column_config={
                "Breakout Index": st.column_config.ProgressColumn(
                    "Breakout Index",
                    help="Composite 0-100 score combining tags, z-score, and goal share",
                    format="%.1f",
                    min_value=0.0,
                    max_value=100.0,
                ),
                "Goal Share %": st.column_config.ProgressColumn(
                    "Goal Share %",
                    help="Percentage of club goals scored by this player",
                    format="%.1f%%",
                    min_value=0.0,
                    max_value=100.0,
                ),
                "NPG / 90": st.column_config.NumberColumn("NPG / 90", format="%.2f"),
                "Last 5 NPG/90": st.column_config.NumberColumn("Last 5 NPG/90", format="%.2f"),
                "Minutes": st.column_config.NumberColumn("Minutes", format="%d"),
                "Goals": st.column_config.NumberColumn("Goals", format="%d"),
                "Apps": st.column_config.NumberColumn("Apps", format="%d"),
                "Age": st.column_config.NumberColumn("Age", format="%d"),
            },
            use_container_width=True,
            hide_index=True,
            height=430,
        )

        # Watchlist / Shortlist Picker & Exports
        st.markdown("#### ⭐ Scout Watchlist & Exports")
        sl_opts, _ = _build_player_options(df_prospects_all.head(500))
        # Ensure already-shortlisted IDs remain selectable even if outside top 500
        existing_ids = set(st.session_state["shortlist_ids"])
        if existing_ids:
            extra_opts, _ = _build_player_options(df_prospects_all[df_prospects_all["player_id"].isin(existing_ids)])
            sl_opts.update(extra_opts)

        id_to_label = {pid: lbl for lbl, (pid, _) in sl_opts.items()}
        default_sl_labels = [id_to_label[pid] for pid in st.session_state["shortlist_ids"] if pid in id_to_label]

        chosen_sl_labels = st.multiselect(
            "Add or remove prospects in your session shortlist:",
            options=list(sl_opts.keys()),
            default=default_sl_labels,
            placeholder="Select players to shortlist and export a brief...",
            key="shortlist_picker",
        )
        st.session_state["shortlist_ids"] = [sl_opts[lbl][0] for lbl in chosen_sl_labels]

        exp1, exp2, exp3 = st.columns([1.1, 1.2, 1.7])
        with exp1:
            csv_bytes = b"\xef\xbb\xbf" + table_data.to_csv(index=False).encode("utf-8")
            st.download_button(
                label="📥 Download Leaderboard (CSV)",
                data=csv_bytes,
                file_name=f"il_scout_leaderboard_{datetime.now().strftime('%Y%m%d')}.csv",
                mime="text/csv",
                use_container_width=True,
            )
        with exp2:
            if st.session_state["shortlist_ids"]:
                shortlist_df = (
                    df_prospects_all[df_prospects_all["player_id"].isin(st.session_state["shortlist_ids"])]
                    .drop_duplicates(subset=["player_id"])
                    .sort_values("breakout_index", ascending=False)
                )
                md_brief = _build_shortlist_markdown(shortlist_df)
                st.download_button(
                    label=f"📝 Export Shortlist Brief ({len(shortlist_df)})",
                    data=md_brief.encode("utf-8"),
                    file_name=f"il_scout_shortlist_{datetime.now().strftime('%Y%m%d')}.md",
                    mime="text/markdown",
                    use_container_width=True,
                )
            else:
                st.button("📝 Export Shortlist Brief (0)", disabled=True, use_container_width=True)

        st.markdown(render_tag_legend(), unsafe_allow_html=True)

        with st.expander("📐 How is the Breakout Index (0–100) calculated?"):
            st.markdown(
                """
                The composite score combines **role/availability signals (up to 70 pts)** with **scoring production (up to 30 pts)**:
                - **U21 Ironman (+25 pts):** Age ≤ 21 and ≥ 80% of available senior team minutes.
                - **Sudden Role Breakout (+25 pts):** +45 avg minutes jump (last 3 vs prior 5 matches) or consecutive bench goals.
                - **Youth-to-Senior Call-Up (+20 pts):** Appeared in or dual-registered across both U19 Youth and Senior divisions.
                - **League Scoring Z-Score (0–15 pts):** `clamp((league_z_score + 1.0) × 5, 0, 15)`
                - **Team Goal Share (0–15 pts):** `clamp(team_goal_share_pct × 0.30, 0, 15)`
                """
            )


# =============================================================================
# TAB 2: PLAYER DEEP-DIVE
# =============================================================================
with tab2:
    st.markdown("### Player Deep-Dive")
    st.caption("Match-by-match minutes & goals, rolling 5-match form, division percentiles, and SCD Type 2 club history.")

    if df_prospects_all.empty:
        st.warning("No player records loaded from the warehouse.")
    else:
        prospects_for_select = df_filtered if not df_filtered.empty else df_prospects_all
        player_options, player_search_index = _build_player_options(prospects_for_select)

        col_search, col_select = st.columns([1, 2])
        with col_search:
            player_search_query = st.text_input(
                "Filter by name, club, or IFA ID",
                value="",
                placeholder="Search player or club...",
                key="tab2_player_search",
            ).strip()

        matched_from_all = False
        if player_search_query:
            tokens = [tok for tok in player_search_query.lower().split() if tok]
            filtered_labels = [
                lbl for lbl, hay in player_search_index.items()
                if all(tok in hay for tok in tokens)
            ]
            if not filtered_labels and len(prospects_for_select) < len(df_prospects_all):
                all_options, all_search_index = _build_player_options(df_prospects_all)
                filtered_labels = [
                    lbl for lbl, hay in all_search_index.items()
                    if all(tok in hay for tok in tokens)
                ]
                if filtered_labels:
                    player_options = all_options
                    matched_from_all = True
        else:
            filtered_labels = list(player_options.keys())

        with col_select:
            if filtered_labels:
                label_title = (
                    f"Select player ({len(filtered_labels)} matches)"
                    if player_search_query
                    else "Select player"
                )
                selected_label = st.selectbox(
                    label_title,
                    options=filtered_labels,
                    index=0,
                    key="tab2_player_select",
                )
            else:
                selected_label = None
                st.selectbox("Select player", options=["No matching players"], disabled=True)

        if matched_from_all:
            st.caption("Showing matches from all divisions (bypassing active sidebar filters).")

        if not selected_label:
            st.info(f"No players matched '{player_search_query}'. Clear or shorten the search query.")
        else:
            selected_player_id, default_league_id = player_options[selected_label]
            df_player_rows = df_prospects_all[df_prospects_all["player_id"] == selected_player_id]
            df_matches_all = load_player_match_history(con, selected_player_id, data_version)

            # Multi-club / dual-squad toggle
            stint_options: list[tuple[str, Optional[int], Optional[int]]] = []
            if not df_matches_all.empty and {"team_id", "league_id"}.issubset(df_matches_all.columns):
                stints_df = (
                    df_matches_all[["team_id", "team_name", "league_id", "league_name_en"]]
                    .drop_duplicates()
                    .reset_index(drop=True)
                )
                if len(stints_df) > 1:
                    for _, sr in stints_df.iterrows():
                        t_id = int(sr["team_id"]) if pd.notna(sr["team_id"]) else None
                        l_id = int(sr["league_id"]) if pd.notna(sr["league_id"]) else None
                        stint_options.append((f"{sr['team_name'] or 'Club'} | {sr['league_name_en'] or ''}", t_id, l_id))
                    stint_options.append(("All Clubs & Competitions (Combined)", None, None))

            selected_stint_team_id: Optional[int] = None
            selected_stint_league_id: Optional[int] = default_league_id
            is_combined_stint = False

            if stint_options:
                stint_labels = [opt[0] for opt in stint_options]
                default_idx = next(
                    (i for i, (_, _, l_id) in enumerate(stint_options) if l_id == default_league_id),
                    0,
                )
                chosen = st.radio(
                    "Player appeared across multiple teams/divisions — choose scope:",
                    options=stint_labels,
                    index=default_idx,
                    horizontal=True,
                )
                _, selected_stint_team_id, selected_stint_league_id = stint_options[stint_labels.index(chosen)]
                is_combined_stint = selected_stint_team_id is None and selected_stint_league_id is None

            if not is_combined_stint and selected_stint_league_id is not None:
                matched = df_player_rows[df_player_rows["league_id"] == selected_stint_league_id]
                player_row = matched.iloc[0] if not matched.empty else df_player_rows.iloc[0]
            else:
                player_row = df_player_rows.iloc[0]

            df_matches = df_matches_all.copy()
            if not df_matches.empty and not is_combined_stint:
                if selected_stint_team_id is not None:
                    df_matches = df_matches[df_matches["team_id"] == selected_stint_team_id]
                if selected_stint_league_id is not None:
                    df_matches = df_matches[df_matches["league_id"] == selected_stint_league_id]

            if is_combined_stint and not df_matches.empty:
                kpi_team = "All Clubs (Combined)"
                kpi_league = "All Competitions"
                kpi_mins = int(df_matches["minutes_played"].sum())
                kpi_goals = int(df_matches["goals_scored"].sum())
                kpi_npg90 = round(kpi_goals * 90.0 / kpi_mins, 2) if kpi_mins > 0 else 0.0
                kpi_yellow = int(df_matches["yellow_cards"].sum())
                kpi_red = int(df_matches["red_cards"].sum())
                kpi_breakout = float(df_player_rows["breakout_index"].max())
                kpi_goal_share = float(player_row.get("team_goal_share_pct", 0.0))
            elif stint_options and not df_matches.empty:
                kpi_team = str(df_matches["team_name"].iloc[-1] or player_row["team_name"])
                kpi_league = str(df_matches["league_name_en"].iloc[-1] or player_row.get("league_name_en", ""))
                kpi_mins = int(df_matches["minutes_played"].sum())
                kpi_goals = int(df_matches["goals_scored"].sum())
                kpi_npg90 = round(kpi_goals * 90.0 / kpi_mins, 2) if kpi_mins > 0 else 0.0
                kpi_yellow = int(df_matches["yellow_cards"].sum())
                kpi_red = int(df_matches["red_cards"].sum())
                kpi_breakout = float(player_row.get("breakout_index", 0.0))
                kpi_goal_share = float(player_row.get("team_goal_share_pct", 0.0))
            else:
                kpi_team = str(player_row["team_name"])
                kpi_league = str(player_row.get("league_name_en", ""))
                kpi_mins = int(player_row.get("minutes_played", 0))
                kpi_goals = int(player_row.get("goals", 0))
                kpi_npg90 = float(player_row.get("npg_per_90", 0.0))
                kpi_yellow = int(player_row.get("yellow_cards", 0) or 0)
                kpi_red = int(player_row.get("red_cards", 0) or 0)
                kpi_breakout = float(player_row.get("breakout_index", 0.0))
                kpi_goal_share = float(player_row.get("team_goal_share_pct", 0.0))

            birth_str = str(player_row["birth_date"])[:10] if pd.notna(player_row.get("birth_date")) else "N/A"
            st.markdown(
                render_player_profile_card(
                    player_name=str(player_row["player_name"]),
                    team_display=kpi_team,
                    league_display=kpi_league,
                    age_display=_format_age(player_row.get("age")),
                    birth_date_display=birth_str,
                    badges_html=render_badges_html(player_row.to_dict()),
                    player_id=selected_player_id,
                    season_id=int(player_row.get("season_id") or 28),
                ),
                unsafe_allow_html=True,
            )

            # Grounded English scout note
            st.markdown(
                render_scout_note_card(generate_grounded_blurb(player_row.to_dict())),
                unsafe_allow_html=True,
            )

            p1, p2, p3, p4, p5, p6 = st.columns(6)
            p1.metric("Breakout Index", f"{kpi_breakout:.1f}")
            p2.metric("Minutes", f"{kpi_mins:,}'")
            p3.metric("Goals", f"{kpi_goals}")
            p4.metric("NPG / 90", f"{kpi_npg90:.2f}")
            p5.metric("Team Goal Share", f"{kpi_goal_share:.1f}%")
            p6.metric("Cards (Y / R)", f"{kpi_yellow} / {kpi_red}")

            st.markdown("<div style='height: 16px;'></div>", unsafe_allow_html=True)

            col_c1, col_c2 = st.columns([1.15, 0.85])
            with col_c1:
                st.markdown("#### Match-by-Match Minutes, Form & Goals")
                if df_matches.empty:
                    st.info("No match appearances found for this player in the warehouse.")
                else:
                    st.plotly_chart(build_match_history_chart(df_matches), use_container_width=True)

            with col_c2:
                st.markdown("#### Division Percentile Radar")
                radar_metrics = [
                    ("minutes_played", "Minutes"),
                    ("pct_available_minutes", "Availability %"),
                    ("goals", "Goals"),
                    ("npg_per_90", "NPG / 90"),
                    ("team_goal_share_pct", "Goal Share %"),
                    ("breakout_index", "Breakout Index"),
                ]
                cats, pcts = _calc_league_percentiles(df_prospects_all, player_row, radar_metrics)
                st.plotly_chart(
                    build_percentile_radar(cats, pcts, str(player_row["player_name"])),
                    use_container_width=True,
                )
                for cat, pct in zip(cats, pcts):
                    pc1, pc2 = st.columns([1.05, 1.95])
                    pc1.caption(f"**{cat}**")
                    pc2.progress(int(min(max(pct, 0.0), 100.0)), text=f"{pct:.0f}th pct")

            # Expandable Game Log
            if not df_matches.empty:
                with st.expander("📋 Match-by-Match Game Log", expanded=False):
                    gl = df_matches.copy()
                    gl["Date"] = gl["full_date"].astype(str).str[:10]
                    gl["Role"] = gl["is_starter"].apply(lambda s: "Starter" if s else "Sub")
                    gl["Clean Sheet"] = gl["is_clean_sheet"].apply(lambda c: "Yes" if c else "No")
                    gl_out = gl[
                        [
                            "Date",
                            "league_name_en",
                            "team_name",
                            "opponent_name",
                            "Role",
                            "minutes_played",
                            "goals_scored",
                            "yellow_cards",
                            "red_cards",
                            "Clean Sheet",
                        ]
                    ].rename(
                        columns={
                            "league_name_en": "League",
                            "team_name": "Club",
                            "opponent_name": "Opponent",
                            "minutes_played": "Minutes",
                            "goals_scored": "Goals",
                            "yellow_cards": "Yellow",
                            "red_cards": "Red",
                        }
                    )
                    st.dataframe(gl_out.sort_values("Date", ascending=False), use_container_width=True, hide_index=True)

            st.markdown("---")
            st.markdown("#### SCD Type 2 Club Transfer Timeline")
            st.caption("Chronological club & division affiliations tracked by `snap_players_scd2`.")
            df_scd2 = load_player_scd2_history(con, selected_player_id, data_version)
            if df_scd2.empty:
                st.info("Single registration recorded — no multi-period club history available yet.")
            else:
                for _, r in df_scd2.iterrows():
                    v_from = str(r["dbt_valid_from"])[:10] if pd.notna(r["dbt_valid_from"]) else "Season Start"
                    v_to = str(r["dbt_valid_to"])[:10] if pd.notna(r["dbt_valid_to"]) else "Present"
                    st.markdown(
                        render_timeline_card(
                            team_name=str(r["team_name"] or "Unknown Club"),
                            league_name=str(r["league_name"] or "Unknown League"),
                            valid_from=v_from,
                            valid_to=v_to,
                            is_current=bool(r["is_current"]),
                        ),
                        unsafe_allow_html=True,
                    )


# =============================================================================
# TAB 3: HEAD-TO-HEAD COMPARISON
# =============================================================================
with tab3:
    st.markdown("### Head-to-Head Comparison")
    st.caption("Compare any two prospects side by side on division percentiles, output metrics, and cumulative workload.")

    if len(df_prospects_all) < 2:
        st.info("At least two prospects are required for head-to-head comparison.")
    else:
        all_h2h_opts, _ = _build_player_options(df_prospects_all)
        all_h2h_labels = list(all_h2h_opts.keys())

        hc1, hc2 = st.columns(2)
        with hc1:
            sel_a = st.selectbox("Player A (Cyan)", options=all_h2h_labels, index=0, key="h2h_a")
        with hc2:
            default_b = 1 if len(all_h2h_labels) > 1 else 0
            sel_b = st.selectbox("Player B (Amber)", options=all_h2h_labels, index=default_b, key="h2h_b")

        pid_a, lid_a = all_h2h_opts[sel_a]
        pid_b, lid_b = all_h2h_opts[sel_b]

        row_a = df_prospects_all[(df_prospects_all["player_id"] == pid_a) & (df_prospects_all["league_id"] == lid_a)].iloc[0]
        row_b = df_prospects_all[(df_prospects_all["player_id"] == pid_b) & (df_prospects_all["league_id"] == lid_b)].iloc[0]

        name_a = str(row_a["player_name"])
        name_b = str(row_b["player_name"])

        h2h_metrics = [
            ("minutes_played", "Minutes"),
            ("pct_available_minutes", "Availability %"),
            ("goals", "Goals"),
            ("npg_per_90", "NPG / 90"),
            ("team_goal_share_pct", "Goal Share %"),
            ("breakout_index", "Breakout Index"),
        ]
        cats, pcts_a = _calc_league_percentiles(df_prospects_all, row_a, h2h_metrics)
        _, pcts_b = _calc_league_percentiles(df_prospects_all, row_b, h2h_metrics)

        rc1, rc2 = st.columns([1.0, 1.0])
        with rc1:
            st.markdown("#### Dual Percentile Radar")
            st.plotly_chart(
                build_percentile_radar(cats, pcts_a, name_a, compare_pcts=pcts_b, compare_name=name_b),
                use_container_width=True,
            )
        with rc2:
            st.markdown("#### Metric-by-Metric Breakdown")
            comp_rows = [
                ("Age", _format_age(row_a.get("age")), _format_age(row_b.get("age")), "—"),
                ("Division", str(row_a.get("league_name_en", "")), str(row_b.get("league_name_en", "")), "—"),
            ]
            for label, col, fmt in [
                ("Breakout Index", "breakout_index", "{:.1f}"),
                ("Appearances", "appearances", "{:.0f}"),
                ("Minutes Played", "minutes_played", "{:.0f}"),
                ("Availability %", "pct_available_minutes", "{:.1f}%"),
                ("Goals", "goals", "{:.0f}"),
                ("NPG / 90", "npg_per_90", "{:.2f}"),
                ("Team Goal Share", "team_goal_share_pct", "{:.1f}%"),
                ("Last 5 NPG / 90", "rolling_npg_per_90", "{:.2f}"),
                ("League Z-Score", "league_z_score", "{:+.2f}"),
            ]:
                va = float(row_a.get(col) or 0.0)
                vb = float(row_b.get(col) or 0.0)
                edge = name_a if va > vb else (name_b if vb > va else "Tied")
                comp_rows.append((label, fmt.format(va), fmt.format(vb), edge))

            st.dataframe(
                pd.DataFrame(comp_rows, columns=["Metric", name_a, name_b, "Edge"]),
                use_container_width=True,
                hide_index=True,
                height=390,
            )

        # Cumulative Trajectory Charts
        df_ma = load_player_match_history(con, pid_a, data_version)
        df_mb = load_player_match_history(con, pid_b, data_version)
        tc1, tc2 = st.columns(2)
        with tc1:
            st.markdown("#### Cumulative Minutes Played")
            st.plotly_chart(build_h2h_cumulative_chart(df_ma, name_a, df_mb, name_b, metric="minutes_played"), use_container_width=True)
        with tc2:
            st.markdown("#### Cumulative Goals Scored")
            st.plotly_chart(build_h2h_cumulative_chart(df_ma, name_a, df_mb, name_b, metric="goals_scored"), use_container_width=True)

        nc1, nc2 = st.columns(2)
        with nc1:
            st.markdown(render_scout_note_card(generate_grounded_blurb(row_a.to_dict()), title=f"Scout Note — {name_a}"), unsafe_allow_html=True)
        with nc2:
            st.markdown(render_scout_note_card(generate_grounded_blurb(row_b.to_dict()), title=f"Scout Note — {name_b}"), unsafe_allow_html=True)


# =============================================================================
# TAB 4: LEAGUE & TRANSFER INTEL
# =============================================================================
with tab4:
    st.markdown("### League & Transfer Intel")
    df_div = load_division_summary(con, data_version)
    div_count = len(df_div) if not df_div.empty else active_leagues_count
    st.caption(
        f"Cross-division benchmarks across all {div_count} IFA divisions, "
        "top U21-developing senior clubs, and live SCD Type 2 transfers."
    )
    st.markdown(f"#### {div_count}-Division Benchmark Summary")
    if df_div.empty:
        st.info("Division benchmark data is unavailable.")
    else:
        st.dataframe(
            df_div.rename(
                columns={
                    "league": "League",
                    "tier": "Tier",
                    "region": "Region",
                    "matches": "Matches",
                    "active_players": "Active Players",
                    "prospects": "Qualified Prospects",
                    "u21_share_pct": "U21 Share %",
                    "avg_age": "Avg Age",
                    "goals_per_match": "Goals / Match",
                    "top_prospect": "Top Prospect",
                    "top_index": "Top Index",
                }
            ),
            column_config={
                "U21 Share %": st.column_config.ProgressColumn("U21 Share %", format="%.1f%%", min_value=0.0, max_value=100.0),
                "Top Index": st.column_config.NumberColumn("Top Index", format="%.1f"),
                "Goals / Match": st.column_config.NumberColumn("Goals / Match", format="%.2f"),
            },
            use_container_width=True,
            hide_index=True,
        )

    st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)

    st.markdown("#### Top Senior Clubs Developing U21 Talent")
    st.caption("Senior clubs ranked by total match minutes entrusted to U21 players this season.")
    df_youth_clubs = load_club_youth_pipeline(con, limit=15, data_version=data_version)
    if df_youth_clubs.empty:
        st.info("No senior U21 club minutes recorded yet.")
    else:
        yc1, yc2 = st.columns([1.25, 0.75])
        with yc1:
            st.plotly_chart(build_club_youth_chart(df_youth_clubs), use_container_width=True)
        with yc2:
            st.dataframe(
                df_youth_clubs[
                    ["club", "league", "u21_players", "u21_minutes", "u21_goals", "u21_minutes_share_pct"]
                ].rename(
                    columns={
                        "club": "Club",
                        "league": "League",
                        "u21_players": "U21s",
                        "u21_minutes": "U21 Mins",
                        "u21_goals": "U21 Goals",
                        "u21_minutes_share_pct": "Share %",
                    }
                ),
                use_container_width=True,
                hide_index=True,
                height=440,
            )

    st.markdown("---")
    st.markdown("#### SCD Type 2 Transfers & Division Changes Feed")
    st.caption("Real club and league transitions captured across timestamped snapshots in `snap_players_scd2`.")
    df_transfers = load_scd2_transfer_feed(con, limit=50, data_version=data_version)
    if df_transfers.empty:
        st.info("No multi-stint club or league transitions detected yet.")
    else:
        st.dataframe(
            df_transfers.rename(
                columns={
                    "player_id": "Player ID",
                    "player_name": "Player",
                    "from_club": "Previous Club",
                    "from_league": "Previous League",
                    "to_club": "New Club",
                    "to_league": "New League",
                    "recorded_date": "Recorded Date",
                }
            ),
            use_container_width=True,
            hide_index=True,
        )


# =============================================================================
# TAB 5: PIPELINE & WAREHOUSE HEALTH
# =============================================================================
with tab5:
    st.markdown("### Pipeline & Warehouse Health")
    st.caption("Real-time observability for ETL ingestion logs, dbt data quality tests, and Kimball Star Schema tables.")

    df_logs = load_etl_run_logs(live_logs_path, data_version)
    dbt_info = load_dbt_test_status(live_health_path, data_version)

    last_sync_str = "Unknown"
    if not df_logs.empty and "finished_at" in df_logs.columns:
        valid_syncs = df_logs["finished_at"].dropna()
        if not valid_syncs.empty:
            last_sync_str = str(valid_syncs.iloc[0])[:19]

    h1, h2, h3, h4, h5 = st.columns(5)
    dob_pct = (
        round(overview.get("players_with_dob", 0) * 100.0 / overview["players_count"], 1)
        if overview["players_count"] > 0
        else 0.0
    )
    h1.metric("Matches Ingested", f"{overview['matches_count']:,}")
    h2.metric("Tracked Players", f"{overview['players_count']:,}")
    h3.metric("DOB / Age Coverage", f"{dob_pct:.1f}%", delta=f"{overview.get('players_with_dob', 0):,} verified")
    h4.metric("Match Events", f"{overview['events_count']:,}")
    h5.metric("Latest Sync (UTC)", last_sync_str)

    fresh_df = overview.get("freshness", pd.DataFrame())
    if isinstance(fresh_df, pd.DataFrame) and not fresh_df.empty:
        with st.expander("📅 Division Data Freshness", expanded=False):
            st.dataframe(fresh_df, use_container_width=True, hide_index=True)

    st.markdown("<div style='height: 14px;'></div>", unsafe_allow_html=True)

    # dbt Quality Dashboard
    st.markdown("#### 🧪 dbt Data Quality Suite")
    if dbt_info:
        total_tests = int(dbt_info.get("total_tests", 0))
        passed_tests = int(dbt_info.get("passed", 0))
        failed_tests = int(dbt_info.get("failed", 0))
        elapsed_sec = float(dbt_info.get("elapsed_time", 0.0))
        pass_pct = round(passed_tests * 100.0 / total_tests, 1) if total_tests > 0 else 0.0

        dt1, dt2, dt3, dt4 = st.columns(4)
        dt1.metric("Total Tests", f"{total_tests}")
        dt2.metric("Passed", f"{passed_tests}", delta=f"{pass_pct:.1f}%")
        dt3.metric("Failed", f"{failed_tests}", delta_color="inverse")
        dt4.metric("Run Duration", f"{elapsed_sec:.2f}s")
        st.caption(
            f"Source: `{dbt_info.get('source', 'unknown')}` • "
            f"Generated: `{str(dbt_info.get('generated_at', ''))[:19]}` • "
            f"[Open Interactive Lineage DAG]({LINEAGE_DOCS_URL})"
        )

        df_tests = dbt_info.get("details", pd.DataFrame())
        if isinstance(df_tests, pd.DataFrame) and not df_tests.empty:
            tf1, tf2 = st.columns([1, 2])
            with tf1:
                status_filter = st.selectbox(
                    "Filter test status",
                    options=["All", "FAIL", "WARN", "PASS"],
                    index=0,
                    key="dbt_status_filter",
                )
            with tf2:
                model_filter = st.text_input(
                    "Filter by test or model name",
                    value="",
                    placeholder="e.g. scd2, breakout_index, dim_players...",
                    key="dbt_model_filter",
                ).strip().lower()

            tests_view = df_tests.copy()
            if status_filter != "All":
                tests_view = tests_view[tests_view["status"] == status_filter]
            if model_filter:
                tests_view = tests_view[
                    tests_view["test_name"].str.lower().str.contains(model_filter, na=False)
                    | tests_view["model_tested"].str.lower().str.contains(model_filter, na=False)
                ]

            st.dataframe(
                tests_view.rename(
                    columns={
                        "test_name": "Test Name",
                        "model_tested": "Model",
                        "status": "Status",
                        "duration_sec": "Duration (s)",
                        "failures": "Failures",
                    }
                ),
                use_container_width=True,
                hide_index=True,
                height=260,
            )
    else:
        st.info("No dbt test summary found. Run `dbt build` and `python src/utils/export_dbt_health.py`.")

    st.markdown("<div style='height: 14px;'></div>", unsafe_allow_html=True)

    # ETL Audit Logs + Throughput Chart
    st.markdown("#### 📜 ETL Ingestion History (`etl_run_logs`)")
    if df_logs.empty:
        st.info("No ETL runs logged yet in `data/bronze/etl_run_logs.parquet`.")
    else:
        st.plotly_chart(build_etl_throughput_chart(df_logs), use_container_width=True)
        logs_view = df_logs.copy()
        for dt_col in ("started_at", "finished_at"):
            if dt_col in logs_view.columns:
                logs_view[dt_col] = logs_view[dt_col].astype(str).str[:19]
        if "status" in logs_view.columns:
            logs_view["status"] = logs_view["status"].apply(lambda s: "🟢 SUCCESS" if s == "SUCCESS" else f"🔴 {s}")

        st.dataframe(
            logs_view.rename(
                columns={
                    "run_id": "Run ID",
                    "started_at": "Started (UTC)",
                    "finished_at": "Finished (UTC)",
                    "matches_scraped": "Matches Scraped",
                    "players_enriched": "Players Enriched",
                    "rows_written": "Rows Written",
                    "status": "Status",
                    "error_message": "Error",
                }
            ),
            use_container_width=True,
            hide_index=True,
            height=240,
        )

    st.markdown("---")
    st.markdown("#### 🗄️ Star Schema Warehouse Inventory")
    inv_df = overview["inventory"]
    if isinstance(inv_df, pd.DataFrame) and not inv_df.empty:
        st.dataframe(inv_df, use_container_width=True, hide_index=True)
    else:
        st.info("No warehouse tables detected.")
