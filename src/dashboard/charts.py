"""Reusable Plotly visualization builders for IL Scout Engine."""

import pandas as pd
import plotly.graph_objects as go

from src.dashboard.theme import PLOTLY_LAYOUT_BASE, TAG_COLORS, TIER_COLORS
from src.reporting.scout_notes import get_primary_tag_label


def build_scout_quadrant_chart(
    df: pd.DataFrame,
    y_metric: str = "npg_per_90",
    color_by: str = "tier",
) -> go.Figure:
    """Interactive quadrant scatter: Minutes Played vs Attacking Output, sized by Breakout Index."""
    y_labels = {
        "npg_per_90": "Non-Penalty Goals / 90",
        "team_goal_share_pct": "Team Goal Share (%)",
        "rolling_npg_per_90": "Last 5 Matches NPG / 90",
    }
    y_title = y_labels.get(y_metric, y_metric)

    plot_df = df.copy()
    if y_metric not in plot_df.columns:
        y_metric = "npg_per_90"

    if color_by == "tag":
        plot_df["_group"] = [get_primary_tag_label(r) for r in plot_df.to_dict("records")]
        color_map = TAG_COLORS
    else:
        plot_df["_group"] = plot_df["tier"].fillna("Unknown").astype(str)
        color_map = TIER_COLORS

    avg_x = float(plot_df["minutes_played"].mean()) if not plot_df.empty else 0.0
    avg_y = float(plot_df[y_metric].mean()) if not plot_df.empty else 0.0

    fig = go.Figure()
    for group_val, sub in plot_df.groupby("_group", sort=True):
        sizes = sub["breakout_index"].fillna(10.0).clip(lower=8.0, upper=100.0) * 0.34 + 7.0
        custom_df = sub[
            ["player_name", "team_name", "league_name_en", "age", "goals", "breakout_index"]
        ].copy()
        custom_df["age"] = custom_df["age"].apply(lambda v: str(int(v)) if pd.notna(v) else "N/A")
        for col in ("player_name", "team_name", "league_name_en"):
            custom_df[col] = custom_df[col].fillna("N/A").astype(str)
        custom_df["goals"] = custom_df["goals"].fillna(0).astype(int)
        custom_df["breakout_index"] = custom_df["breakout_index"].fillna(0.0).astype(float)

        fig.add_trace(
            go.Scatter(
                x=sub["minutes_played"],
                y=sub[y_metric],
                mode="markers",
                name=str(group_val),
                marker=dict(
                    size=sizes,
                    color=color_map.get(str(group_val), "#94a3b8"),
                    opacity=0.82,
                    line=dict(color="rgba(15, 23, 42, 0.85)", width=1),
                ),
                customdata=custom_df.values,
                hovertemplate=(
                    "<b>%{customdata[0]}</b> (Age %{customdata[3]})<br>"
                    "%{customdata[1]} — %{customdata[2]}<br>"
                    "Minutes: %{x}' | Goals: %{customdata[4]}<br>"
                    f"{y_title}: %{{y:.2f}}<br>"
                    "Breakout Index: <b>%{customdata[5]:.1f}</b><extra></extra>"
                ),
            )
        )

    fig.add_vline(
        x=avg_x,
        line_dash="dot",
        line_color="rgba(148, 163, 184, 0.45)",
        annotation_text=f"Avg Mins ({avg_x:.0f}')",
        annotation_position="top right",
        annotation_font=dict(size=10, color="#94a3b8"),
    )
    fig.add_hline(
        y=avg_y,
        line_dash="dot",
        line_color="rgba(148, 163, 184, 0.45)",
        annotation_text=f"Avg {y_title} ({avg_y:.2f})",
        annotation_position="bottom right",
        annotation_font=dict(size=10, color="#94a3b8"),
    )

    fig.update_layout(
        **PLOTLY_LAYOUT_BASE,
        height=430,
        margin=dict(l=55, r=25, t=35, b=50),
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="left",
            x=0,
            title=None,
        ),
        xaxis=dict(
            title="Minutes Played",
            gridcolor="rgba(51, 65, 85, 0.4)",
            zeroline=False,
        ),
        yaxis=dict(
            title=y_title,
            gridcolor="rgba(51, 65, 85, 0.4)",
            zeroline=False,
        ),
    )
    return fig


def build_match_history_chart(df_matches: pd.DataFrame) -> go.Figure:
    """Dual-axis match-by-match chart: minutes bars, 5-match rolling average line, and goals."""
    plot_df = df_matches.copy()
    plot_df["match_label"] = plot_df.apply(
        lambda r: f"{str(r['full_date'])[:10]} vs {r['opponent_name'] or 'Opp'}",
        axis=1,
    )
    if "rolling_avg_mins_5" not in plot_df.columns:
        plot_df["rolling_avg_mins_5"] = plot_df["minutes_played"].rolling(window=5, min_periods=1).mean().round(1)

    fig = go.Figure()
    fig.add_trace(
        go.Bar(
            x=plot_df["match_label"],
            y=plot_df["minutes_played"],
            name="Minutes Played",
            marker_color="#2563eb",
            opacity=0.88,
            customdata=plot_df[["team_name", "league_name_en"]].fillna("").values,
            hovertemplate=(
                "<b>%{x}</b><br>%{customdata[0]} (%{customdata[1]})<br>"
                "Minutes: %{y}'<extra></extra>"
            ),
        )
    )
    fig.add_trace(
        go.Scatter(
            x=plot_df["match_label"],
            y=plot_df["rolling_avg_mins_5"],
            name="5-Match Avg Mins",
            mode="lines+markers",
            line=dict(color="#38bdf8", width=2.2, dash="dash"),
            marker=dict(size=5, color="#38bdf8"),
            hovertemplate="5-Match Rolling Avg: %{y:.1f}'<extra></extra>",
        )
    )

    if plot_df["goals_scored"].sum() > 0:
        goal_rows = plot_df[plot_df["goals_scored"] > 0]
        fig.add_trace(
            go.Scatter(
                x=goal_rows["match_label"],
                y=goal_rows["goals_scored"],
                name="Goals Scored",
                mode="markers+text",
                text=goal_rows["goals_scored"].apply(lambda g: f"⚽ {int(g)}"),
                textposition="top center",
                yaxis="y2",
                marker=dict(size=12, color="#f59e0b", symbol="star"),
                hovertemplate="Goals: %{y}<extra></extra>",
            )
        )

    max_mins = max(100, int(plot_df["minutes_played"].max() * 1.18))
    max_goals = max(3, int(plot_df["goals_scored"].max() + 1))

    fig.update_layout(
        **PLOTLY_LAYOUT_BASE,
        height=390,
        margin=dict(l=45, r=45, t=40, b=75),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0),
        xaxis=dict(showgrid=False, tickangle=-25, tickfont=dict(size=10, color="#94a3b8")),
        yaxis=dict(
            title=dict(text="Minutes", font=dict(color="#38bdf8", size=12)),
            range=[0, max_mins],
            gridcolor="rgba(51, 65, 85, 0.4)",
        ),
        yaxis2=dict(
            title=dict(text="Goals", font=dict(color="#f59e0b", size=12)),
            tickfont=dict(color="#f59e0b"),
            overlaying="y",
            side="right",
            range=[0, max_goals],
            showgrid=False,
            dtick=1,
        ),
    )
    return fig


def build_percentile_radar(
    categories: list[str],
    player_pcts: list[float],
    player_name: str,
    compare_pcts: list[float] | None = None,
    compare_name: str | None = None,
) -> go.Figure:
    """Single-player or overlaid dual-player league percentile radar chart."""
    fig = go.Figure()
    fig.add_trace(
        go.Scatterpolar(
            r=player_pcts + [player_pcts[0]],
            theta=categories + [categories[0]],
            name=player_name,
            fill="toself",
            fillcolor="rgba(56, 189, 248, 0.28)",
            line=dict(color="#38bdf8", width=2.5),
            marker=dict(size=7, color="#38bdf8"),
            hovertemplate="%{theta}: %{r:.1f}th pct<extra>" + player_name + "</extra>",
        )
    )

    if compare_pcts is not None and compare_name:
        fig.add_trace(
            go.Scatterpolar(
                r=compare_pcts + [compare_pcts[0]],
                theta=categories + [categories[0]],
                name=compare_name,
                fill="toself",
                fillcolor="rgba(245, 158, 11, 0.22)",
                line=dict(color="#f59e0b", width=2.5),
                marker=dict(size=7, color="#f59e0b"),
                hovertemplate="%{theta}: %{r:.1f}th pct<extra>" + compare_name + "</extra>",
            )
        )

    fig.update_layout(
        **PLOTLY_LAYOUT_BASE,
        height=390,
        margin=dict(l=45, r=45, t=38, b=35),
        showlegend=bool(compare_pcts),
        legend=dict(orientation="h", yanchor="bottom", y=1.06, xanchor="center", x=0.5),
        polar=dict(
            bgcolor="rgba(15, 23, 42, 0.65)",
            radialaxis=dict(
                visible=True,
                range=[0, 100],
                tickvals=[25, 50, 75, 100],
                tickfont=dict(size=9, color="#64748b"),
                gridcolor="rgba(51, 65, 85, 0.55)",
            ),
            angularaxis=dict(
                gridcolor="rgba(51, 65, 85, 0.55)",
                tickfont=dict(size=11, color="#e2e8f0"),
            ),
        ),
    )
    return fig


def build_h2h_cumulative_chart(
    df_m1: pd.DataFrame,
    name1: str,
    df_m2: pd.DataFrame,
    name2: str,
    metric: str = "minutes_played",
) -> go.Figure:
    """Compare cumulative minutes or goals across match sequence for two players."""
    title_map = {"minutes_played": "Cumulative Minutes", "goals_scored": "Cumulative Goals"}
    y_title = title_map.get(metric, metric)

    fig = go.Figure()
    for df_m, label, color in ((df_m1, name1, "#38bdf8"), (df_m2, name2, "#f59e0b")):
        if df_m.empty or metric not in df_m.columns:
            continue
        sorted_m = df_m.sort_values(["full_date", "match_id"]).reset_index(drop=True)
        fig.add_trace(
            go.Scatter(
                x=list(range(1, len(sorted_m) + 1)),
                y=sorted_m[metric].cumsum(),
                name=label,
                mode="lines+markers",
                line=dict(color=color, width=2.8),
                marker=dict(size=7, color=color),
                hovertemplate=f"{label} — Match %{{x}}: %{{y}}<extra></extra>",
            )
        )

    fig.update_layout(
        **PLOTLY_LAYOUT_BASE,
        height=340,
        margin=dict(l=50, r=25, t=38, b=45),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0),
        xaxis=dict(title="Match Sequence #", dtick=1, gridcolor="rgba(51, 65, 85, 0.35)"),
        yaxis=dict(title=y_title, gridcolor="rgba(51, 65, 85, 0.4)"),
    )
    return fig


def build_club_youth_chart(df_clubs: pd.DataFrame) -> go.Figure:
    """Horizontal bar chart ranking senior clubs by total U21 minutes played."""
    plot_df = df_clubs.sort_values("u21_minutes", ascending=True).copy()
    fig = go.Figure(
        go.Bar(
            x=plot_df["u21_minutes"],
            y=plot_df["club"],
            orientation="h",
            marker=dict(
                color=plot_df["u21_minutes_share_pct"],
                colorscale=[[0, "#1d4ed8"], [0.5, "#38bdf8"], [1, "#10b981"]],
                showscale=True,
                colorbar=dict(title="U21 Min %", len=0.85),
            ),
            customdata=plot_df[["league", "u21_players", "u21_goals", "u21_minutes_share_pct"]].values,
            hovertemplate=(
                "<b>%{y}</b> (%{customdata[0]})<br>"
                "U21 Minutes: %{x:,}' (%{customdata[3]:.1f}% of club mins)<br>"
                "U21 Players Used: %{customdata[1]} | U21 Goals: %{customdata[2]}<extra></extra>"
            ),
        )
    )
    fig.update_layout(
        **PLOTLY_LAYOUT_BASE,
        height=max(320, len(plot_df) * 28 + 80),
        margin=dict(l=20, r=25, t=20, b=40),
        xaxis=dict(title="Total U21 Senior Minutes", gridcolor="rgba(51, 65, 85, 0.4)"),
        yaxis=dict(showgrid=False, tickfont=dict(size=11)),
    )
    return fig


def build_etl_throughput_chart(df_logs: pd.DataFrame) -> go.Figure:
    """Time-series chart of matches scraped and rows written across ETL runs."""
    plot_df = df_logs.copy()
    plot_df["started_dt"] = pd.to_datetime(plot_df["started_at"], errors="coerce")
    plot_df = plot_df.dropna(subset=["started_dt"]).sort_values("started_dt")
    plot_df["run_label"] = plot_df["started_dt"].dt.strftime("%Y-%m-%d %H:%M")

    fig = go.Figure()
    fig.add_trace(
        go.Bar(
            x=plot_df["run_label"],
            y=plot_df["matches_scraped"],
            name="Matches Scraped",
            marker_color="#38bdf8",
        )
    )
    fig.add_trace(
        go.Scatter(
            x=plot_df["run_label"],
            y=plot_df["rows_written"],
            name="Rows Written",
            mode="lines+markers",
            yaxis="y2",
            line=dict(color="#10b981", width=2.2),
            marker=dict(size=6, color="#10b981"),
        )
    )
    fig.update_layout(
        **PLOTLY_LAYOUT_BASE,
        height=290,
        margin=dict(l=45, r=45, t=35, b=65),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0),
        xaxis=dict(showgrid=False, tickangle=-25, tickfont=dict(size=10, color="#94a3b8")),
        yaxis=dict(title="Matches", gridcolor="rgba(51, 65, 85, 0.4)"),
        yaxis2=dict(
            title=dict(text="Rows Written", font=dict(color="#10b981")),
            tickfont=dict(color="#10b981"),
            overlaying="y",
            side="right",
            showgrid=False,
        ),
    )
    return fig
