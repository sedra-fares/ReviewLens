import html
from collections import Counter
from datetime import datetime, timedelta, timezone
from analytics import render_analytics
import pandas as pd
import streamlit as st
import altair as alt
from pymongo.errors import PyMongoError
from components.kpi_card import render_kpi_card
from analytics import render_analytics
from reports import render_llm_reports
from db import get_feedback_collection, get_review_windows_collection, get_reviews_collection


# ============================================================
# PRODUCT INTELLIGENCE PAGE
# ============================================================

BLUE = "#2563EB"
DARK_BLUE = "#172B4D"
LIGHT_BLUE = "#EFF6FF"
GREEN = "#16A34A"
RED = "#DC2626"
GRAY = "#64748B"
FEATURE_SENTIMENTS = ["Positive", "Negative", "Neutral", "Other"]
SENTIMENT_COLORS = [
    "#22A06B",  # Positive
    "#DC4C4C",  # Negative
    "#94A3B8",  # Neutral
    "#D4A54A",  # Other
]
MIN_FEATURE_MENTIONS = 2
REVIEW_WINDOW_DURATION = timedelta(days=90)
RATING_WINDOW_FIELDS = {
    f"rating_{number}_count": f"{number} {'star' if number == 1 else 'stars'}"
    for number in range(1, 6)
}


def _safe_text(value, fallback="Not available"):
    if value is None:
        return fallback
    if isinstance(value, float) and pd.isna(value):
        return fallback
    if isinstance(value, list):
        value = " ".join(str(item) for item in value)
    value = str(value).strip()
    return value if value else fallback


def _get_product_image(product):
    image_fields = [
        "image",
        "image_url",
        "thumbnail",
        "product_image",
        "cover_image",
    ]

    for field in image_fields:
        value = product.get(field)
        if isinstance(value, str) and value.startswith(("http://", "https://")):
            return value

    for field in ["images", "image_urls"]:
        value = product.get(field)
        if isinstance(value, list) and value:
            first = value[0]

            if isinstance(first, str) and first.startswith(("http://", "https://")):
                return first

            if isinstance(first, dict):
                for key in ["hi_res", "large", "thumb", "url"]:
                    image_url = first.get(key)
                    if isinstance(image_url, str) and image_url.startswith(
                        ("http://", "https://")
                    ):
                        return image_url

    return None


def _render_metric_cards(metrics):
    cards = []
    for label, value, description in metrics:
        description_html = (
            f'<div class="metric-description">{html.escape(description)}</div>'
            if description else ""
        )
        cards.append(
            f'<div class="metric-card">'
            f'<div class="metric-label">{html.escape(label)}</div>'
            f'<div class="metric-value">{html.escape(str(value))}</div>'
            f'{description_html}</div>'
        )
    st.html('<div class="metric-grid">' + "".join(cards) + "</div>")

def _section_title(title, subtitle=None):

    subtitle_html = (
        f'<div class="rl-section-subtitle">'
        f'{html.escape(subtitle)}</div>'
        if subtitle else ""
    )

    st.html(f"""
        <div class="rl-section-header">

            <div class="rl-section-title">
                {html.escape(title)}
            </div>

            {subtitle_html}

        </div>
    """)

def _sentiment_color(sentiment):
    sentiment = str(sentiment).lower()

    if "positive" in sentiment:
        return GREEN
    if "negative" in sentiment:
        return RED
    return GRAY


def _normalize_sentiment(value):
    value = str(value).strip().lower()

    if value in ["positive", "pos"]:
        return "Positive"
    if value in ["negative", "neg"]:
        return "Negative"
    if value in ["neutral", "neu"]:
        return "Neutral"

    return "Other"


def _prepare_feature_feedback(feedback_df):
    required_columns = {"feature_normalized", "feedback_type"}
    if feedback_df.empty or not required_columns.issubset(feedback_df.columns):
        return pd.DataFrame()

    names = feedback_df["feature_normalized"].map(
        lambda value: value.strip() if isinstance(value, str) else ""
    )
    accepted_type = feedback_df["feedback_type"].map(
        lambda value: isinstance(value, str)
        and value.lower() in {"feature", "feature_feedback"}
    )
    valid_feature = names.ne("") & accepted_type
    df = feedback_df.loc[valid_feature].copy()
    df["feature_normalized"] = names.loc[valid_feature]

    if "sentiment" in df.columns:
        df["sentiment_label"] = df["sentiment"].apply(_normalize_sentiment)
    else:
        df["sentiment_label"] = "Other"

    return df


def _summarize_recurring_features(feature_df):
    if feature_df.empty:
        return pd.DataFrame(
            columns=["feature_normalized", *FEATURE_SENTIMENTS, "Feature Feedback Mentions"]
        )

    summary = (
        feature_df.groupby(["feature_normalized", "sentiment_label"])
        .size()
        .unstack(fill_value=0)
        .reindex(columns=FEATURE_SENTIMENTS, fill_value=0)
    )
    summary["Feature Feedback Mentions"] = summary.sum(axis=1)
    return (
        summary.loc[summary["Feature Feedback Mentions"] >= MIN_FEATURE_MENTIONS]
        .reset_index()
        .sort_values(
            ["Feature Feedback Mentions", "feature_normalized"],
            ascending=[False, True],
        )
    )


def _displayed_features(summary, key):
    top_n = 10
    if len(summary) > top_n and st.checkbox(
        f"Show More ({len(summary) - top_n} additional features)", key=key
    ):
        return summary
    return summary.head(top_n)

def _render_feature_sentiment(displayed):
    st.markdown("#### Feature Sentiment")
    st.caption("Sentiment distribution across product features.")

    if displayed.empty:
        st.info("No recurring features are available.")
        return

    sentiments = [
        sentiment
        for sentiment in FEATURE_SENTIMENTS
        if displayed[sentiment].sum() > 0
    ]

    colors = dict(zip(FEATURE_SENTIMENTS, SENTIMENT_COLORS))

    max_mentions = displayed["Feature Feedback Mentions"].max()

    chart_df = displayed.melt(
        id_vars=["feature_normalized"],
        value_vars=sentiments,
        var_name="Sentiment",
        value_name="Mentions",
    )

    chart_df["Sentiment Order"] = chart_df["Sentiment"].map(
        {name: i for i, name in enumerate(sentiments)}
    )

    chart = (
        alt.Chart(chart_df)
        .mark_bar(size=15)
        .encode(
            x=alt.X(
                "Mentions:Q",
                title="Number of Mentions",
                stack="zero",
                scale=alt.Scale(
                    domain=[0, max(1, float(max_mentions) * 1.2)]
                ),
                axis=alt.Axis(
                    format="d",
                    tickCount=6,
                    tickMinStep=1,
                    gridColor="#EDF2F7",
                    titlePadding=10,
                ),
            ),
            y=alt.Y(
                "feature_normalized:N",
                sort=displayed["feature_normalized"].tolist(),
                title=None,
                axis=alt.Axis(
                    labelLimit=150,
                    labelOverlap=False,
                    labelPadding=8,
                ),
            ),
            color=alt.Color(
                "Sentiment:N",
                scale=alt.Scale(
                    domain=sentiments,
                    range=[colors[s] for s in sentiments],
                ),
                legend=alt.Legend(
                    title=None,
                    orient="bottom",
                    direction="horizontal",
                    symbolType="circle",
                    symbolSize=90,
                    labelFontSize=12,
                    labelColor="#64748B",
                    offset=8,
                    padding=0,
                    columnPadding=16,
                ),
            ),
            order=alt.Order(
                "Sentiment Order:Q",
                sort="ascending",
            ),
            tooltip=[
                alt.Tooltip(
                    "feature_normalized:N",
                    title="Feature",
                ),
                alt.Tooltip("Sentiment:N"),
                alt.Tooltip("Mentions:Q", format="d"),
            ],
        )
        .properties(height=alt.Step(26))
        .configure_view(strokeWidth=0)
        .configure_axis(
            domain=False,
            tickSize=0,
            labelPadding=8,
            labelColor="#64748B",
            titleColor="#64748B",
            labelFontSize=12,
        )
    )

    st.altair_chart(chart, use_container_width=True)

def _render_feature_importance(displayed):
    st.markdown("#### Feature Importance")
    st.caption("Most frequently mentioned product features.")

    if displayed.empty:
        st.info("No recurring features are available.")
        return

    displayed = displayed.rename(
        columns={"feature_normalized": "Feature"}
    )

    chart_df = displayed[
        ["Feature", "Feature Feedback Mentions"]
    ]

    max_mentions = chart_df["Feature Feedback Mentions"].max()

    base = alt.Chart(chart_df).encode(
        x=alt.X(
            "Feature Feedback Mentions:Q",
            title="Number of Mentions",
            scale=alt.Scale(
                domain=[0, max(1, float(max_mentions) * 1.2)]
            ),
            axis=alt.Axis(
                format="d",
                tickCount=6,
                tickMinStep=1,
                gridColor="#EDF2F7",
                titlePadding=10,
            ),
        ),
        y=alt.Y(
            "Feature:N",
            sort=displayed["Feature"].tolist(),
            title=None,
            axis=alt.Axis(
                labelLimit=150,
                labelOverlap=False,
                labelPadding=8,
            ),
        ),
    )

    bars = base.mark_bar(
        color="#315B91",
        size=15,
        cornerRadiusEnd=4,
    ).encode(
        tooltip=[
            alt.Tooltip("Feature:N"),
            alt.Tooltip(
                "Feature Feedback Mentions:Q",
                title="Total Mentions",
                format="d",
            ),
        ]
    )

    labels = base.mark_text(
        align="left",
        baseline="middle",
        dx=7,
        fontSize=12,
        fontWeight="bold",
        color="#102541",
    ).encode(
        text=alt.Text(
            "Feature Feedback Mentions:Q",
            format="d",
        )
    )

    chart = (
        (bars + labels)
        .properties(height=alt.Step(26))
        .configure_view(strokeWidth=0)
        .configure_axis(
            domain=False,
            tickSize=0,
            labelPadding=8,
            labelColor="#64748B",
            titleColor="#64748B",
            labelFontSize=12,
        )
    )

    st.altair_chart(chart, use_container_width=True)

    st.caption("Importance is measured by mention frequency.")

def _render_product_sentiment_overview(parent_asin, feedback, feature_df):

    st.markdown("#### Sentiment Overview")
    st.caption("Customer feedback sentiment distribution.")

    scope = st.radio(
        "Sentiment Scope",
        ["Overall", "Feature", "General"],
        horizontal=True,
        key=f"product_sentiment_scope_{parent_asin}",
        label_visibility="collapsed",
    )

    if scope == "Feature":
        counts = Counter(feature_df.get("sentiment_label", ()))
    else:
        counts = Counter(
            _normalize_sentiment(row.get("sentiment"))
            for row in feedback
            if scope == "Overall"
            or row.get("feedback_type") == "general"
        )

    if counts:
        _render_sentiment_breakdown(counts)
    else:
        st.caption(
            f"No feedback mentions are available "
            f"in the {scope.lower()} scope."
        )

def _render_sentiment_breakdown(counts):

    sentiments = [
        label for label in FEATURE_SENTIMENTS
        if label in ("Positive", "Negative") or counts[label]
    ]

    total = sum(counts.values())

    sentiment_data = pd.DataFrame([
        {
            "Sentiment": label,
            "Mentions": counts[label],
            "Share": counts[label] / total,
        }
        for label in sentiments
    ])

    colors = dict(zip(FEATURE_SENTIMENTS, SENTIMENT_COLORS))

    donut = (
        alt.Chart(sentiment_data)
        .mark_arc(
            innerRadius=65,
            outerRadius=88,
            cornerRadius=4,
            padAngle=0.025,
        )
        .encode(
            theta=alt.Theta("Mentions:Q"),
            color=alt.Color(
                "Sentiment:N",
                scale=alt.Scale(
                    domain=sentiments,
                    range=[colors[label] for label in sentiments],
                ),
                legend=alt.Legend(
                    title=None,
                    orient="bottom",
                    direction="horizontal",
                    labelFontSize=12,
                    symbolType="circle",
                    symbolSize=100,
                    labelLimit=180,
                    labelExpr=(
                            "datum.label + ' ' + "
                            + str(
                        {
                            label: f"{counts[label] / total:.1%}"
                            for label in sentiments
                        }
                    )
                            + "[datum.label]"
                    ),
                ),
            ),
            tooltip=[
                alt.Tooltip("Sentiment:N"),
                alt.Tooltip(
                    "Mentions:Q",
                    title="Feedback mentions",
                    format=",d",
                ),
                alt.Tooltip(
                    "Share:Q",
                    title="Percentage",
                    format=".2%",
                ),
            ],
        )
    )

    center_data = pd.DataFrame({
        "Total": [f"{total:,}"],
        "Label": ["Feedback mentions"],
    })

    center_value = (
        alt.Chart(center_data)
        .mark_text(
            color=DARK_BLUE,
            fontSize=28,
            fontWeight="bold",
            dy=-9,
        )
        .encode(text="Total:N")
    )

    center_label = (
        alt.Chart(center_data)
        .mark_text(
            color=GRAY,
            fontSize=11,
            dy=16,
        )
        .encode(text="Label:N")
    )

    chart = (
        (donut + center_value + center_label)
        .properties(height=235)
        .configure_view(strokeWidth=0)
    )

    st.altair_chart(chart, use_container_width=True)

    if counts["Other"]:
        st.caption(
            "Other includes missing or unrecognized sentiment."
        )


def _utc_datetime(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("The timestamp must include a time zone.")
    return value.astimezone(timezone.utc)


def _sentiment_period_bounds(event_time, interval):
    day = event_time.replace(hour=0, minute=0, second=0, microsecond=0)
    if interval == "Weekly":
        start = day - timedelta(days=day.weekday())
        return start, start + timedelta(days=7)

    months = 1 if interval == "Monthly" else 3
    month_offset = ((day.month - 1) // months) * months
    start = day.replace(month=month_offset + 1, day=1)
    year_offset, end_month = divmod(month_offset + months, 12)
    return start, start.replace(year=start.year + year_offset, month=end_month + 1)


def _sentiment_trend_periods(mentions, interval):
    """Group dated feedback mentions into observed UTC calendar periods."""
    buckets = {}
    for timestamp, sentiment in mentions:
        try:
            bounds = _sentiment_period_bounds(_utc_datetime(timestamp), interval)
        except (ValueError, OverflowError):
            continue
        buckets.setdefault(bounds, Counter())[sentiment] += 1

    periods = []
    segment = 0
    previous_end = None
    for (start, end), counts in sorted(buckets.items()):
        if previous_end is not None and start != previous_end:
            segment += 1
        total = sum(counts.values())
        periods.append({
            "period_start": start,
            "period_start_utc": start.isoformat().replace("+00:00", "Z"),
            "period_end_utc": end.isoformat().replace("+00:00", "Z"),
            "segment": segment,
            "total_feedback": total,
            "positive_feedback": counts["Positive"],
            "negative_feedback": counts["Negative"],
            "positive_rate": counts["Positive"] / total,
            "negative_rate": counts["Negative"] / total,
            "sample_size": f"n={total:,}",
        })
        previous_end = end
    return periods

def _render_sentiment_trends(
        parent_asin,
        feedback,
        feature_df,
        recurring_features,
):

    _section_title(
        "Sentiment Trends Over Time",
        "Track how customer sentiment evolves throughout the product's review history.",
    )

    with st.container(
            border=True,
            key="sentiment_trends_card",
    ):

        # ----------------------------------------------------
        # FILTERS
        # ----------------------------------------------------

        scope_col, feature_col, interval_col = st.columns(
            [1.4, 1, 1],
            gap="medium",
        )

        with scope_col:
            scope = st.radio(
                "Trend Scope",
                ["Product-level", "Feature-level"],
                horizontal=True,
                key=f"trend_scope_{parent_asin}",
            )

        with interval_col:
            interval = st.selectbox(
                "Time Interval",
                ["Quarterly", "Monthly", "Weekly"],
                key=f"trend_interval_{parent_asin}",
            )

        if scope == "Feature-level":

            if recurring_features.empty:
                st.info(
                    "No recurring features are available for this product."
                )
                return

            with feature_col:
             feature = st.selectbox(
        "Select Feature",
        options=recurring_features[
            "feature_normalized"
        ].tolist(),
        key=f"trend_feature_{parent_asin}",
    )

            selected = feature_df.loc[
                feature_df["feature_normalized"].eq(feature)
            ]

            mentions = selected.reindex(
                columns=["event_timestamp", "sentiment_label"]
            ).itertuples(index=False, name=None)

        else:

            selected = feedback

            mentions = (
                (
                    row.get("event_timestamp"),
                    _normalize_sentiment(row.get("sentiment")),
                )
                for row in feedback
            )

        periods = _sentiment_trend_periods(
            mentions,
            interval,
        )

        skipped = len(selected) - sum(
            period["total_feedback"]
            for period in periods
        )

        if skipped:
            st.caption(
                f"Excluded {skipped:,} mentions without "
                "a valid event timestamp."
            )

        if not periods:
            st.info(
                "No dated feedback mentions are available "
                "for this selection."
            )
            return

        # ----------------------------------------------------
        # TREND SUMMARY
        # ----------------------------------------------------

        latest = periods[-1]

        change = (
            (latest["positive_rate"] - periods[0]["positive_rate"])
            * 100
            if len(periods) > 1
            else None
        )

        change_display = (
            f"{change:+.1f} pp"
            if change is not None
            else "N/A"
        )

        latest_period = latest["period_start"].strftime(
            "%d %b %Y" if interval == "Weekly" else "%b %Y"
        )

        st.html(f"""
            <div class="rl-trend-metrics">

                <div class="rl-trend-metric">

                    <div class="rl-trend-label">
                        Latest Positive Rate
                    </div>

                    <div class="rl-trend-value positive">
                        {latest["positive_rate"]:.1%}
                    </div>

                    <div class="rl-trend-description">
                        {latest["positive_feedback"]:,}
                        of {latest["total_feedback"]:,} mentions
                    </div>

                </div>

                <div class="rl-trend-metric">

                    <div class="rl-trend-label">
                        Latest Negative Rate
                    </div>

                    <div class="rl-trend-value negative">
                        {latest["negative_rate"]:.1%}
                    </div>

                    <div class="rl-trend-description">
                        {latest["negative_feedback"]:,}
                        of {latest["total_feedback"]:,} mentions
                    </div>

                </div>

                <div class="rl-trend-metric">

                    <div class="rl-trend-label">
                        Positive Rate Change
                    </div>

                    <div class="rl-trend-value">
                        {change_display}
                    </div>

                    <div class="rl-trend-description">
                        First to latest observed period
                    </div>

                </div>

            </div>

            <div class="rl-trend-period">
                Latest observed period: {latest_period}
                · {latest["total_feedback"]:,} feedback mentions
            </div>
        """)

        # ----------------------------------------------------
        # SENTIMENT TREND CHART
        # ----------------------------------------------------

        trend_df = pd.DataFrame(periods)

        chart = alt.Chart(trend_df).encode(
            x=alt.X(
                "period_start:T",
                title="Period Start (UTC)",
                scale=alt.Scale(type="utc"),
                axis=alt.Axis(
                    format=(
                        "%d %b %Y"
                        if interval == "Weekly"
                        else "%b %Y"
                    ),
                    labelOverlap=True,
                    labelAngle=0,
                    labelPadding=12,
                    grid=False,
                    tickCount=8,
                ),
            )
        )

        rate_axis = alt.Axis(
            format=".0%",
            values=[0, 0.25, 0.50, 0.75, 1],
            grid=True,
            gridColor="#E8EDF3",
            labelPadding=8,
        )

        rate_scale = alt.Scale(domain=[0, 1])

        line = (
            chart
            .transform_fold(
                ["positive_rate", "negative_rate"],
                as_=["rate_type", "rate"],
            )
            .transform_calculate(
                Sentiment=(
                    "datum.rate_type === 'positive_rate' "
                    "? 'Positive' : 'Negative'"
                )
            )
            .mark_line(
                strokeWidth=2.5,
                point=alt.OverlayMarkDef(
                    filled=True,
                    size=45,
                    stroke="white",
                    strokeWidth=1,
                ),
            )
            .encode(
                y=alt.Y(
                    "rate:Q",
                    title="Share of Feedback",
                    scale=rate_scale,
                    axis=rate_axis,
                ),
                color=alt.Color(
                    "Sentiment:N",
                    scale=alt.Scale(
                        domain=["Positive", "Negative"],
                        range=["#22A06B", "#DC4C4C"],
                    ),
                    legend=None,
                ),
                detail="segment:N",
                order="period_start:T",
                tooltip=[
                    alt.Tooltip(
                        "period_start_utc:N",
                        title="Period Start (UTC)",
                    ),
                    alt.Tooltip(
                        "period_end_utc:N",
                        title="Period End (UTC)",
                    ),
                    alt.Tooltip(
                        "total_feedback:Q",
                        title="Total Feedback",
                        format=",d",
                    ),
                    alt.Tooltip(
                        "positive_feedback:Q",
                        title="Positive Mentions",
                        format=",d",
                    ),
                    alt.Tooltip(
                        "negative_feedback:Q",
                        title="Negative Mentions",
                        format=",d",
                    ),
                    alt.Tooltip(
                        "positive_rate:Q",
                        title="Positive Rate",
                        format=".1%",
                    ),
                    alt.Tooltip(
                        "negative_rate:Q",
                        title="Negative Rate",
                        format=".1%",
                    ),
                ],
            )
        )

        line = (
            line
            .properties(height=320)
            .configure_view(strokeWidth=0)
            .configure_axis(
                domain=False,
                tickSize=0,
                labelColor="#64748B",
                titleColor="#64748B",
                labelFontSize=11,
                titleFontSize=12,
                titleFontWeight="normal",
                titlePadding=15,
            )
            .configure_legend(
                labelColor="#64748B",
            )
            .configure(
                background="transparent",
            )
        )

        st.altair_chart(
            line,
            use_container_width=True,
        )

def _prepare_review_windows(records, parent_asin):
    """Validate persisted windows without replacing or deriving any counts."""
    windows = []
    seen_ids = set()
    for record in records:
        window_id = record.get("window_id")
        if (
            record.get("parent_asin") != parent_asin
            or not isinstance(window_id, str)
            or not window_id.strip()
            or window_id in seen_ids
            or record.get("window_duration") != "90 days"
        ):
            continue

        try:
            start = _utc_datetime(record.get("window_start"))
            end = _utc_datetime(record.get("window_end"))
        except (ValueError, OverflowError):
            continue
        if end - start != REVIEW_WINDOW_DURATION:
            continue

        total = record.get("review_count")
        ratings = {field: record.get(field) for field in RATING_WINDOW_FIELDS}
        counts = [total, *ratings.values()]
        if any(not isinstance(count, int) or isinstance(count, bool) or count < 0 for count in counts):
            continue
        if sum(ratings.values()) != total:
            continue

        windows.append({
            "window_id": window_id,
            "window_start": start,
            "window_end": end,
            "window_start_utc": start.isoformat().replace("+00:00", "Z"),
            "window_end_utc": end.isoformat().replace("+00:00", "Z"),
            "review_count": total,
            **ratings,
        })
        seen_ids.add(window_id)

    return sorted(windows, key=lambda window: (window["window_start"], window["window_id"]))

def _render_review_activity(parent_asin):

    _section_title(
        "Review Activity & Rating Distribution Over Time",
        "Explore historical review volume and customer ratings across 90-day windows.",
    )

    with st.container(
            border=True,
            key="review_activity_card",
    ):

        # ----------------------------------------------------
        # LOAD SPARK WINDOW DATA
        # ----------------------------------------------------

        projection = {
            "_id": 0,
            "parent_asin": 1,
            "window_id": 1,
            "window_start": 1,
            "window_end": 1,
            "window_duration": 1,
            "review_count": 1,
            **dict.fromkeys(RATING_WINDOW_FIELDS, 1),
        }

        try:
            records = list(
                get_review_windows_collection().find(
                    {"parent_asin": parent_asin},
                    projection,
                )
            )

        except PyMongoError:
            st.warning(
                "Stored review windows could not be loaded."
            )
            return

        windows = _prepare_review_windows(
            records,
            parent_asin,
        )

        skipped = len(records) - len(windows)

        if skipped:
            st.warning(
                f"Skipped {skipped:,} invalid review window records."
            )

        if not windows:
            st.info(
                "No valid Spark review windows are available "
                "for this product."
            )
            return

        # ----------------------------------------------------
        # REVIEW ACTIVITY SUMMARY
        # ----------------------------------------------------

        total_reviews = sum(
            window["review_count"]
            for window in windows
        )

        peak_window = max(
            windows,
            key=lambda window: window["review_count"],
        )

        peak_reviews = peak_window["review_count"]

        active_windows = sum(
            window["review_count"] > 0
            for window in windows
        )

        st.html(f"""
            <div class="rl-trend-metrics">

                <div class="rl-trend-metric">

                    <div class="rl-trend-label">
                        Total Windowed Reviews
                    </div>

                    <div class="rl-trend-value">
                        {total_reviews:,}
                    </div>

                    <div class="rl-trend-description">
                        Across stored review windows
                    </div>

                </div>

                <div class="rl-trend-metric">

                    <div class="rl-trend-label">
                        Peak Review Volume
                    </div>

                    <div class="rl-trend-value">
                        {peak_reviews:,}
                    </div>

                    <div class="rl-trend-description">
                        Highest count in a 90-day window
                    </div>

                </div>

                <div class="rl-trend-metric">

                    <div class="rl-trend-label">
                        Active Windows
                    </div>

                    <div class="rl-trend-value">
                        {active_windows:,}
                    </div>

                    <div class="rl-trend-description">
                        Windows containing reviews
                    </div>

                </div>

            </div>
        """)

        # ----------------------------------------------------
        # PREPARE CHART DATA
        # ----------------------------------------------------

        window_data = pd.DataFrame(windows).rename(
            columns=RATING_WINDOW_FIELDS
        )

        rating_labels = list(
            RATING_WINDOW_FIELDS.values()
        )

        domain_length = (
                max(window["window_end"] for window in windows)
                - min(window["window_start"] for window in windows)
        )

        if domain_length >= timedelta(days=365):

            time_axis = alt.Axis(
                format="%Y",
                tickCount=alt.TimeIntervalStep(
                    interval="year",
                    step=1,
                ),
                labelOverlap=True,
                labelAngle=0,
                labelPadding=12,
                grid=False,
            )

        else:

            time_axis = alt.Axis(
                format="%b %Y",
                labelOverlap=True,
                labelAngle=0,
                labelPadding=12,
                grid=False,
            )

        # ----------------------------------------------------
        # REVIEW ACTIVITY CHART
        # ----------------------------------------------------

        chart = (
            alt.Chart(window_data)

            .transform_fold(
                rating_labels,
                as_=["Rating", "Rating Count"],
            )

            .transform_stack(
                stack="Rating Count",
                groupby=["window_id"],
                offset="zero",
                sort=[
                    alt.SortField(
                        "Rating",
                        order="ascending",
                    )
                ],
                as_=["segment_start", "segment_end"],
            )

            .mark_bar(
                orient="vertical",
                stroke="white",
                strokeWidth=0.5,
            )

            .encode(

                x=alt.X(
                    "window_start:T",
                    title="Review Event Time (UTC)",
                    scale=alt.Scale(
                        type="utc",
                        nice=False,
                    ),
                    axis=time_axis,
                ),

                x2=alt.X2("window_end:T"),

                y=alt.Y(
                    "segment_end:Q",
                    title="Number of Reviews",
                    axis=alt.Axis(
                        grid=True,
                        gridColor="#E8EDF3",
                        labelPadding=8,
                        tickMinStep=1,
                        format="d",
                    ),
                ),

                y2=alt.Y2("segment_start:Q"),

                color=alt.Color(
                    "Rating:N",
                    scale=alt.Scale(
                        domain=rating_labels,
                        range=[
                            "#CBD5E1",
                            "#A5BBD4",
                            "#7E9FC3",
                            "#527CA9",
                            "#30598B",
                        ],
                    ),
                    legend=alt.Legend(
                        title=None,
                        orient="top",
                        direction="horizontal",
                        columns=5,
                        symbolType="square",
                        symbolSize=110,
                        labelFontSize=12,
                        labelColor="#64748B",
                        columnPadding=20,
                        offset=15,
                    ),
                ),

                tooltip=[
                    alt.Tooltip(
                        "window_start_utc:N",
                        title="Window Start (UTC)",
                    ),
                    alt.Tooltip(
                        "window_end_utc:N",
                        title="Window End (UTC)",
                    ),
                    alt.Tooltip(
                        "review_count:Q",
                        title="Total Reviews",
                        format=",d",
                    ),
                    *[
                        alt.Tooltip(
                            f"{label}:Q",
                            format=",d",
                        )
                        for label in rating_labels
                    ],
                ],
            )

            .properties(height=320)

            .configure_view(strokeWidth=0)

            .configure_axis(
                domain=False,
                tickSize=0,
                labelColor="#64748B",
                titleColor="#64748B",
                labelFontSize=11,
                titleFontSize=12,
                titleFontWeight="normal",
                titlePadding=15,
            )

            .configure(
                background="transparent",
            )
        )

        st.altair_chart(
            chart,
            use_container_width=True,
        )

        # ----------------------------------------------------
        # PROCESSING INFORMATION
        # ----------------------------------------------------

        st.html("""
            <div class="rl-window-metadata">
                <span>
                    <strong>Processing:</strong>
                    Spark Structured Streaming
                </span>
                <span>
                    <strong>Window:</strong> 90 days
                </span>
                <span>
                    <strong>Watermark:</strong> 7 days
                </span>
                <span>
                    <strong>Source:</strong> MongoDB
                </span>
            </div>
        """)

def get_product_image(product):
    """Return the main product image URL."""

    images = product.get("images") or {}

    if not isinstance(images, dict):
        return None

    variants = images.get("variant") or []

    main_index = (
        variants.index("MAIN")
        if "MAIN" in variants
        else 0
    )

    for quality in ["hi_res", "large", "thumb"]:

        urls = images.get(quality) or []

        if isinstance(urls, str):
            return urls

        if isinstance(urls, list):

            if main_index < len(urls):
                url = urls[main_index]

                if isinstance(url, str) and url.strip():
                    return url

            for url in urls:
                if isinstance(url, str) and url.strip():
                    return url

    return None

# ============================================================
# MAIN RENDER FUNCTION
# ============================================================

def render_product_intelligence(product: dict):
    """
    Render the Product Intelligence page for a selected product.
    """

    parent_asin = (
        product.get("parent_asin")
        or product.get("asin")
        or product.get("product_id")
    )

    product_title = _safe_text(
        product.get("title")
        or product.get("product_title")
        or product.get("name"),
        "Untitled Product",
    )

    brand = _safe_text(
        product.get("brand") or product.get("brand_name"),
        "Unknown Brand",
    )

    description = _safe_text(
        product.get("description")
        or product.get("product_description"),
        "",
    )

    # Keep the overview compact: show only short descriptions (one line).
    if description and len(description) > 140:
        description = ""

    product_type = _safe_text(
        product.get("product_type")
        or product.get("category")
        or product.get("main_category"),
        "Not specified",
    )

    product_image = get_product_image(product)
    if not parent_asin:
        st.error("Product ID is missing.")
        return

    # --------------------------------------------------------
    # FETCH REVIEWS
    # --------------------------------------------------------

    reviews_collection = get_reviews_collection()
    feedback_collection = get_feedback_collection()

    reviews = list(
        reviews_collection.find(
            {"parent_asin": parent_asin},
            {
                "_id": 0,
                "review_id": 1,
                "parent_asin": 1,
                "rating": 1,
                "title": 1,
                "text": 1,
                "review_text": 1,
                "review_body": 1,
                "user_id": 1,
                "timestamp": 1,
                "review_date": 1,
                "brand": 1,
                "product_type": 1,
            },
        )
    )

    review_ids = {
        review_id for review in reviews
        if isinstance(review_id := review.get("review_id"), str) and review_id.strip()
    }

    feedback = []

    if review_ids:
        feedback = list(
            feedback_collection.find(
                {"parent_asin": parent_asin, "review_id": {"$in": sorted(review_ids)}},
                {
                    "_id": 0,
                    "review_id": 1,
                    "feedback_type": 1,
                    "feature_raw": 1,
                    "feature_normalized": 1,
                    "opinion": 1,
                    "sentiment": 1,
                    "event_timestamp": 1,
                    "source_text": 1,
                    "nlp_text": 1,
                    "user_id": 1,
                },
            )
        )

    feedback_df = pd.DataFrame(feedback)
    feature_df = _prepare_feature_feedback(feedback_df)
    recurring_features = _summarize_recurring_features(feature_df)

    # --------------------------------------------------------
    # PAGE STYLING
    # --------------------------------------------------------

    st.markdown(
        f"""
        <style>
        .section-heading {{
            border-left: 5px solid {BLUE};
            padding-left: 14px;
            margin-top: 28px;
            margin-bottom: 18px;
        }}

        .section-heading h2 {{
            color: {DARK_BLUE};
            font-size: 26px;
            font-weight: 750;
            margin: 0;
        }}

        .section-subtitle {{
            color: {GRAY};
            font-size: 14px;
            margin-top: 6px;
            margin-bottom: 0;
        }}

        .metric-grid {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(min(100%, 130px), 1fr));
            grid-auto-rows: 1fr;
            gap: 12px;
        }}

        .metric-card {{
            background: #FFFFFF;
            border: 1px solid #DCE6F5;
            border-top: 4px solid {BLUE};
            border-radius: 12px;
            padding: 14px 16px;
            min-height: 115px;
            overflow-wrap: anywhere;
            box-shadow: 0 2px 8px rgba(37, 99, 235, 0.05);
        }}

        .metric-label {{
            color: {GRAY};
            font-size: 13px;
            font-weight: 600;
        }}

        .metric-value {{
            color: {DARK_BLUE};
            font-size: 27px;
            font-weight: 750;
            margin-top: 8px;
        }}

        .metric-description {{
            color: {GRAY};
            font-size: 12px;
            margin-top: 4px;
        }}

        .sentiment-breakdown {{
            list-style: none;
            padding: 0;
            margin: 0;
            display: grid;
            gap: 4px;
            color: #334155;
        }}

        .sentiment-swatch {{
            display: inline-block;
            width: 9px;
            height: 9px;
            margin-right: 8px;
            border-radius: 50%;
        }}

        .product-header {{
            background: linear-gradient(145deg, #FFFFFF 0%, {LIGHT_BLUE} 100%);
            border: 1px solid #DBEAFE;
            border-radius: 18px;
            padding: 24px;
            margin-bottom: 20px;
            box-shadow: 0 4px 14px rgba(37, 99, 235, 0.06);
        }}

        .product-title {{
            color: {DARK_BLUE};
            font-size: 27px;
            font-weight: 750;
            margin-bottom: 8px;
        }}

        .product-description {{
            color: #334155;
            font-size: 14px;
            line-height: 1.5;
            margin-top: 12px;
            white-space: nowrap;
            overflow: hidden;
            text-overflow: ellipsis;
            max-width: 100%;
        }}

        .product-id {{
            color: {BLUE};
            font-size: 13px;
            font-weight: 650;
            margin-top: 8px;
        }}
        </style>
        """,
        unsafe_allow_html=True,
    )

    # --------------------------------------------------------
    # PRODUCT OVERVIEW
    # --------------------------------------------------------

    brand_names = {
        "amazon basics": "Amazon Basics",
        "apple": "Apple",
        "asus": "ASUS",
        "fintie": "Fintie",
        "logitech": "Logitech",
        "samsung": "Samsung",
        "sandisk": "SanDisk",
        "sony": "Sony",
        "tp-link": "TP-Link",
        "ugreen": "UGREEN",
    }

    display_brand = brand_names.get(
        brand.lower().strip(),
        brand.title(),
    )

    image_html = (
        f'<img src="{html.escape(product_image, quote=True)}" '
        f'alt="{html.escape(product_title, quote=True)}">'
        if product_image
        else '<span class="rl-product-placeholder">▣</span>'
    )

    st.html(f"""
        <div class="rl-product-header">

            <div class="rl-product-image">
                {image_html}
            </div>

            <div class="rl-product-details">

                <div class="rl-product-eyebrow">
                    PRODUCT INTELLIGENCE
                </div>

                <div class="rl-product-name">
                    {html.escape(product_title)}
                </div>

                <div class="rl-product-metadata">

                    <span class="rl-product-brand">
                        {html.escape(display_brand)}
                    </span>

                    <span class="rl-product-category">
                        {html.escape(product_type)}
                    </span>

                </div>

                <div class="rl-product-asin">
                    ASIN: {html.escape(str(parent_asin))}
                </div>

            </div>

        </div>
    """)
    # --------------------------------------------------------
    # RATING AND PRODUCT METRICS
    # --------------------------------------------------------

    ratings = pd.Series(
        [
            rating for review in reviews
            if isinstance(rating := review.get("rating"), int)
            and not isinstance(rating, bool)
            and 1 <= rating <= 5
        ],
        dtype="int64",
    )

    average_rating = (
        float(ratings.mean())
        if not ratings.empty
        else None
    )

    distinct_customers = len(
        {
            user_id.strip() for review in reviews
            if isinstance(user_id := review.get("user_id"), str) and user_id.strip()
        }
    )

    # --------------------------------------------------------
    # PRODUCT KPI CARDS
    # --------------------------------------------------------

    columns = st.columns(6, gap="small")

    metrics = [
        {
            "label": "Average Rating",
            "value": (
                f"{average_rating:.2f} / 5"
                if average_rating is not None
                else "N/A"
            ),
            "description": "Across processed reviews",
            "icon": "rating",
            "color": "amber",
            "rating": average_rating,
        },
        {
            "label": "Total Reviews",
            "value": f"{len(reviews):,}",
            "description": "Processed product reviews",
            "icon": "reviews",
            "color": "purple",
        },
        {
            "label": "Total Feedback",
            "value": f"{len(feedback):,}",
            "description": "Extracted customer feedback",
            "icon": "feedback",
            "color": "green",
        },
        {
            "label": "Distinct Customers",
            "value": f"{distinct_customers:,}",
            "description": "Unique customer IDs",
            "icon": "customers",
            "color": "blue",
        },
        {
            "label": "Feature Opinions",
            "value": f"{len(feature_df):,}",
            "description": "Feature-specific feedback",
            "icon": "features",
            "color": "teal",
        },
        {
            "label": "Recurring Features",
            "value": f"{len(recurring_features):,}",
            "description": "Features with at least 2 mentions",
            "icon": "recurring",
            "color": "indigo",
        },
    ]

    for column, metric in zip(columns, metrics):
        with column:
            render_kpi_card(
                **metric,
                compact=True,
            )
    # --------------------------------------------------------
    # RATING DISTRIBUTION
    # --------------------------------------------------------


    # --------------------------------------------------------
    # CUSTOMER FEEDBACK OVERVIEW
    # --------------------------------------------------------
    st.divider()
    _section_title(
        "Customer Feedback Overview",
        "Understand customer ratings and feedback sentiment.",
    )

    rating_col, sentiment_col = st.columns(2, gap="medium")

    with rating_col:

        with st.container(
                border=True,
                key="rating_overview_card",
        ):

            st.markdown("#### Rating Distribution")
            st.caption("Customer ratings across processed reviews.")

            if not ratings.empty:

                rating_distribution = (
                    ratings.value_counts()
                    .sort_index()
                    .reindex([1, 2, 3, 4, 5], fill_value=0)
                    .rename_axis("Rating")
                    .reset_index(name="Reviews")
                )

                rating_distribution["Rating"] = (
                        rating_distribution["Rating"]
                        .astype(int)
                        .astype(str) + " Star"
                )

                rating_order = [
                    "5 Star",
                    "4 Star",
                    "3 Star",
                    "2 Star",
                    "1 Star",
                ]

                base = alt.Chart(rating_distribution).encode(
                    y=alt.Y(
                        "Rating:N",
                        sort=rating_order,
                        title=None,
                        axis=alt.Axis(
                            labelFontSize=12,
                            ticks=False,
                            domain=False,
                        ),
                    ),
                    x=alt.X(
                        "Reviews:Q",
                        title="Number of Reviews",
                        scale=alt.Scale(
                            domain=[
                                0,
                                max(
                                    1,
                                    float(
                                        rating_distribution["Reviews"].max()
                                    ) * 1.2,
                                    ),
                            ],
                        ),
                        axis=alt.Axis(
                            format="d",
                            tickMinStep=1,
                            gridColor="#EDF2F7",
                        ),
                    ),
                )

                bars = base.mark_bar(
                    cornerRadiusEnd=5,
                    size=25,
                ).encode(
                    color=alt.Color(
                        "Rating:N",
                        scale=alt.Scale(
                            domain=rating_order,
                            range=[
                                "#315B91",
                                "#527BAA",
                                "#82A3C9",
                                "#A8BED8",
                                "#CBD8E8",
                            ],
                        ),
                        legend=None,
                    ),
                    tooltip=["Rating", "Reviews"],
                )

                labels = base.mark_text(
                    align="left",
                    dx=7,
                    color=DARK_BLUE,
                    fontSize=12,
                    fontWeight="bold",
                ).encode(
                    text=alt.Text("Reviews:Q", format=",d")
                )

                rating_chart = (
                    (bars + labels)
                    .properties(height=235)
                    .configure_view(strokeWidth=0)
                )

                st.altair_chart(
                    rating_chart,
                    use_container_width=True,
                )

                st.caption(
                    f"Based on {len(ratings):,} valid customer ratings."
                )

            else:
                st.info("Rating data is not available.")

    with sentiment_col:

        with st.container(
                border=True,
                key="sentiment_overview_card",
        ):

            _render_product_sentiment_overview(
                parent_asin,
                feedback,
                feature_df,
            )

    st.divider()

    # --------------------------------------------------------
    # FEATURE INSIGHTS
    # --------------------------------------------------------

    _section_title(
        "Feature Insights",
        "Explore what customers discuss most and how they feel about each feature.",
    )

    if recurring_features.empty:
        st.info("No recurring features are available.")

    else:
        displayed_features = _displayed_features(
            recurring_features,
            "feature_insights_show_more",
        )

        sentiment_col, importance_col = st.columns(
            2,
            gap="medium",
        )

        with sentiment_col:
            with st.container(
                    border=True,
                    key="feature_sentiment_card",
            ):
                _render_feature_sentiment(displayed_features)

        with importance_col:
            with st.container(
                    border=True,
                    key="feature_importance_card",
            ):
                _render_feature_importance(displayed_features)

    st.divider()
    # --------------------------------------------------------
    # SENTIMENT TRENDS OVER TIME
    # --------------------------------------------------------

    _render_sentiment_trends(
        parent_asin,
        feedback,
        feature_df,
        recurring_features,
    )

    st.divider()

    # --------------------------------------------------------
    # SPARK EVENT-TIME ANALYSIS
    # --------------------------------------------------------

    _render_review_activity(parent_asin)

    st.divider()

    # --------------------------------------------------------
    # AI PRODUCT REPORT
    # --------------------------------------------------------

    _section_title(
        "AI Product Report",
        "AI-generated customer insights, detected issues "
        "and actionable product recommendations.",
    )

    render_llm_reports(parent_asin)

    st.divider()

    # --------------------------------------------------------
    # CMS & HLL ANALYTICS
    # --------------------------------------------------------
    render_analytics(parent_asin)
