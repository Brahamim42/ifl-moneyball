"""Dependency-free scouting tag metadata and deterministic English scout notes.

Uses only Python stdlib so both the reporting CLI and Streamlit Community Cloud
(where requirements.txt is minimal) can import it safely without extra packages.
"""

from typing import Any

SCOUT_TAG_META: list[dict[str, str]] = [
    {
        "column": "is_u21_ironman",
        "key": "ironman",
        "icon": "🛡️",
        "label": "U21 Ironman",
        "badge_class": "badge-ironman",
        "color": "#10b981",
        "description": (
            "Aged 21 or under while playing at least 80% of the club's available "
            "senior-division match minutes."
        ),
    },
    {
        "column": "is_sudden_role_breakout",
        "key": "role_breakout",
        "icon": "⚡",
        "label": "Sudden Role Breakout",
        "badge_class": "badge-breakout",
        "color": "#f59e0b",
        "description": (
            "Average minutes jumped by +45 or more in the last 3 matches versus the "
            "prior 5, or scored off the bench in consecutive appearances."
        ),
    },
    {
        "column": "is_youth_senior_callup",
        "key": "callup",
        "icon": "🚀",
        "label": "Youth-to-Senior Call-Up",
        "badge_class": "badge-callup",
        "color": "#8b5cf6",
        "description": (
            "Appeared in or holds dual registration across both U19 Youth and Senior "
            "league competitions during the season."
        ),
    },
]

TAG_META_BY_COL: dict[str, dict[str, str]] = {t["column"]: t for t in SCOUT_TAG_META}


def format_badge_labels(player: dict[str, Any], include_icon: bool = True) -> list[str]:
    """Return English display labels for all active scouting tags on a player record."""
    labels: list[str] = []
    for meta in SCOUT_TAG_META:
        if player.get(meta["column"]):
            label = f"{meta['icon']} {meta['label']}" if include_icon else meta["label"]
            labels.append(label)
    return labels


def get_primary_tag_label(player: dict[str, Any]) -> str:
    """Return the highest-priority scouting tag label for chart color grouping."""
    for meta in SCOUT_TAG_META:
        if player.get(meta["column"]):
            return meta["label"]
    return "Production Watchlist"


def generate_grounded_blurb(player: dict[str, Any]) -> str:
    """Generate a strictly grounded, deterministic 2-sentence English scouting note.

    100% derived from Gold warehouse metrics with zero invented player traits.
    """
    name = str(player.get("player_name") or "Player")
    raw_age = player.get("age")
    age_valid = raw_age is not None and str(raw_age) not in ("", "nan", "NaN", "None")
    age_clause = f" (age {int(float(raw_age))})" if age_valid else ""

    goals = int(player.get("goals") or 0)
    goal_word = "goal" if goals == 1 else "goals"
    minutes = int(player.get("minutes_played") or 0)
    npg = float(player.get("npg_per_90") or 0.0)
    share = float(player.get("team_goal_share_pct") or 0.0)
    team = str(player.get("team_name") or "his club")
    score = float(player.get("breakout_index") or 0.0)
    z_score = float(player.get("league_z_score") or 0.0)

    # Sentence 1: Verified attacking output & playing time
    s1 = (
        f"{name}{age_clause} has logged {goals} {goal_word} in {minutes} minutes for {team}, "
        f"accounting for {share:.1f}% of team goals at {npg:.2f} non-penalty goals per 90."
    )

    # Sentence 2: Breakout score & active scouting signals or z-score benchmark
    active_signals: list[str] = []
    if player.get("is_u21_ironman"):
        active_signals.append("plays 80%+ of available senior minutes as a U21 Ironman")
    if player.get("is_sudden_role_breakout"):
        active_signals.append("shows a sudden role breakout in recent appearances")
    if player.get("is_youth_senior_callup"):
        active_signals.append("bridges Youth and Senior squads as a call-up prospect")

    if active_signals:
        if len(active_signals) == 1:
            signal_text = active_signals[0]
        elif len(active_signals) == 2:
            signal_text = f"{active_signals[0]} and {active_signals[1]}"
        else:
            signal_text = ", ".join(active_signals[:-1]) + f", and {active_signals[-1]}"
        s2 = f"He carries a Breakout Index of {score:.1f} and {signal_text}."
    else:
        s2 = (
            f"He carries a Breakout Index of {score:.1f} with a league scoring "
            f"z-score of {z_score:+.2f} relative to division peers."
        )

    return f"{s1} {s2}"
