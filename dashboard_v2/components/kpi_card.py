
import html
import base64
import streamlit as st


ICONS = {
    "products": """
        <path d="M21 8l-9-5-9 5v8l9 5 9-5z"/>
        <path d="M3 8l9 5 9-5"/>
        <path d="M12 13v8"/>
        <path d="M7.5 5.5l9 5"/>
    """,

    "reviews": """
        <path d="M3 3h18v14H8l-5 4z"/>
        <path d="M7 8h10M7 12h7"/>
    """,

    "feedback": """
        <path d="M3 3h15v12H8l-5 4z"/>
        <path d="M7 7h7M7 11h5"/>
        <path d="M21 7v13h-8l-4 2v-4"/>
    """,

    "rating": """
        <path d="M12 2l3.1 6.3 6.9 1-5 4.9
                 1.2 6.9-6.2-3.3-6.2 3.3
                 1.2-6.9-5-4.9 6.9-1z"/>
    """,
    "customers": """
        <circle cx="9" cy="7" r="3"/>
        <path d="M3 21v-3a6 6 0 0 1 12 0v3"/>
        <path d="M16 4a3 3 0 0 1 0 6"/>
        <path d="M18 14a5 5 0 0 1 3 5v2"/>
    """,

    "features": """
        <rect x="3" y="3" width="7" height="7" rx="1"/>
        <rect x="14" y="3" width="7" height="7" rx="1"/>
        <rect x="3" y="14" width="7" height="7" rx="1"/>
        <rect x="14" y="14" width="7" height="7" rx="1"/>
    """,

    "recurring": """
        <path d="M17 2l4 4-4 4"/>
        <path d="M3 11V9a3 3 0 0 1 3-3h15"/>
        <path d="M7 22l-4-4 4-4"/>
        <path d="M21 13v2a3 3 0 0 1-3 3H3"/>
    """,
}


def render_icon(icon):

    colors = {
        "products": "#315B91",
        "reviews": "#7C3AED",
        "feedback": "#059669",
        "rating": "#D97706",
        "customers": "#315B91",
        "features": "#0D9488",
        "recurring": "#6366F1",
    }

    color = colors.get(icon, "#2563EB")

    svg = f"""
        <svg xmlns="http://www.w3.org/2000/svg"
             width="24"
             height="24"
             viewBox="0 0 24 24"
             fill="none"
             stroke="{color}"
             stroke-width="1.8"
             stroke-linecap="round"
             stroke-linejoin="round">
            {ICONS.get(icon, "")}
        </svg>
    """

    encoded = base64.b64encode(
        svg.encode("utf-8")
    ).decode("utf-8")

    return (
        f'<img src="data:image/svg+xml;base64,{encoded}" '
        f'width="24" height="24" alt="">'
    )


def render_stars(rating):

    if rating is None:
        return ""

    rating = max(0, min(5, float(rating)))

    percentage = rating / 5 * 100

    return f"""
        <div class="kpi-stars"
             role="img"
             aria-label="{rating:.2f} out of 5 stars">

            <div class="kpi-stars-empty">
                ★★★★★
            </div>

            <div class="kpi-stars-filled"
                 style="width: {percentage}%;">
                ★★★★★
            </div>

        </div>
    """


def render_kpi_card(
        label,
        value,
        description,
        icon,
        color="blue",
        rating=None,
        compact=False,
):

    safe_label = html.escape(str(label))
    safe_value = html.escape(str(value))
    safe_description = html.escape(str(description))
    safe_color = html.escape(str(color), quote=True)

    stars = render_stars(rating)
    card_class = (
        "rl-kpi-card rl-kpi-compact"
        if compact
        else "rl-kpi-card"
    )
    st.html(f"""
        <div class="{card_class}">

            <div class="rl-kpi-top">

                <div class="rl-kpi-icon {safe_color}">
                    {render_icon(icon)}
                </div>

                <div class="rl-kpi-content">

                    <div class="rl-kpi-label">
                        {safe_label}
                    </div>

                    <div class="rl-kpi-value">
                        {safe_value}
                    </div>

                </div>

            </div>

            <div class="rl-kpi-divider"></div>

            <div class="rl-kpi-footer">

                {stars}

                <div class="rl-kpi-description">
                    {safe_description}
                </div>

            </div>

        </div>
    """)
