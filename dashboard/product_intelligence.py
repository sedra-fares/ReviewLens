import html
from collections import Counter
from datetime import datetime, timedelta, timezone

import pandas as pd
import streamlit as st
import altair as alt
from pymongo.errors import PyMongoError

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
SENTIMENT_COLORS = [GREEN, RED, GRAY, "#B45309"]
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
        f'<p class="section-subtitle">{html.escape(subtitle)}</p>'
        if subtitle
        else ""
    )

    st.markdown(
        f"""
        <div class="section-heading">
            <h2>{html.escape(title)}</h2>
            {subtitle_html}
        </div>
        """,
        unsafe_allow_html=True,
    )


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


def _render_feature_sentiment(summary):
    _section_title(
        "Feature-level Sentiment Analysis",
        "Explore customer sentiment for the most discussed product features.",
    )

    if summary.empty:
        st.info("No recurring features are available for sentiment analysis.")
        return

    displayed = _displayed_features(summary, "feature_sentiment_show_more")
    sentiments = (
        FEATURE_SENTIMENTS if displayed["Other"].any() else FEATURE_SENTIMENTS[:-1]
    )

    chart_df = displayed.melt(
        id_vars=["feature_normalized"],
        value_vars=sentiments,
        var_name="Sentiment",
        value_name="Mentions",
    )

    chart = (
        alt.Chart(chart_df)
        .mark_bar()
        .encode(
            x=alt.X(
                "Mentions:Q",
                title="Number of Mentions",
            ),
            y=alt.Y(
                "feature_normalized:N",
                sort=displayed["feature_normalized"].tolist(),
                title="Feature",
            ),
            color=alt.Color(
                "Sentiment:N",
                scale=alt.Scale(
                    domain=sentiments,
                    range=SENTIMENT_COLORS[:len(sentiments)],
                ),
                legend=alt.Legend(title="Sentiment"),
            ),
            tooltip=["feature_normalized", "Sentiment", "Mentions"],
        )
        .properties(height=max(300, len(displayed) * 36))
    )

    st.altair_chart(chart, use_container_width=True)

    st.caption(
        "Counts represent stored feature feedback. "
        "Missing or unrecognized sentiment is grouped as Other."
    )


def _render_feature_importance(summary):
    _section_title(
        "Feature Importance and Customer Interest",
        "Features are ranked by how frequently customers mention them.",
    )

    if summary.empty:
        st.info("No recurring features are available to rank.")
        return

    displayed = _displayed_features(summary, "feature_importance_show_more").rename(
        columns={"feature_normalized": "Feature"}
    )

    chart = (
        alt.Chart(displayed[["Feature", "Feature Feedback Mentions"]])
        .mark_bar(color=BLUE, cornerRadiusEnd=4)
        .encode(
            x=alt.X("Feature Feedback Mentions:Q", title="Number of Mentions"),
            y=alt.Y(
                "Feature:N", sort=displayed["Feature"].tolist(), title="Feature"
            ),
            tooltip=["Feature", "Feature Feedback Mentions"],
        )
        .properties(height=max(300, len(displayed) * 36))
    )

    st.altair_chart(chart, use_container_width=True)

    st.caption(
        "Customer interest is measured by the number of feedback records "
        "mentioning each feature. This is mention frequency, not a causal "
        "or statistical importance score."
    )


def _render_product_sentiment_overview(parent_asin, feedback, feature_df):
    with st.container(border=True):
        st.markdown("**Product Sentiment Overview**")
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
                if scope == "Overall" or row.get("feedback_type") == "general"
            )

        if counts:
            _render_sentiment_breakdown(counts)
        else:
            st.caption(f"No feedback mentions are available in the {scope.lower()} scope.")


def _render_sentiment_breakdown(counts):
    sentiments = [
        label for label in FEATURE_SENTIMENTS
        if label in ("Positive", "Negative") or counts[label]
    ]
    total = sum(counts.values())
    sentiment_data = pd.DataFrame([
        {"Sentiment": label, "Mentions": counts[label], "Share": counts[label] / total}
        for label in sentiments
    ])
    colors = dict(zip(FEATURE_SENTIMENTS, SENTIMENT_COLORS))
    donut = (
        alt.Chart(sentiment_data)
        .mark_arc(innerRadius=40, outerRadius=58)
        .encode(
            theta=alt.Theta("Mentions:Q"),
            color=alt.Color(
                "Sentiment:N",
                scale=alt.Scale(domain=sentiments, range=[colors[label] for label in sentiments]),
                legend=None,
            ),
            tooltip=[
                alt.Tooltip("Sentiment:N"),
                alt.Tooltip("Mentions:Q", title="Feedback mentions", format=",d"),
                alt.Tooltip("Share:Q", title="Share in selected scope", format=".2%"),
            ],
        )
    )
    center = alt.Chart(pd.DataFrame({"Total": [f"{total:,}"]})).mark_text(
        color=DARK_BLUE, fontSize=19, fontWeight="bold"
    ).encode(text="Total:N")
    chart_col, counts_col = st.columns([1, 2], vertical_alignment="center")
    with chart_col:
        st.altair_chart((donut + center).properties(height=126), use_container_width=True)
    with counts_col:
        rows = [
            f'<li><span class="sentiment-swatch" style="background:{colors[label]}"></span>'
            f'<strong>{label}</strong> · {counts[label]:,} mentions ({counts[label] / total:.2%})</li>'
            for label in sentiments
        ]
        st.html('<ul class="sentiment-breakdown">' + "".join(rows) + "</ul>")
        st.caption("Percentages use all feedback mentions in the selected scope.")
        if counts["Other"]:
            st.caption("Other includes missing or unrecognized sentiment.")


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


def _render_sentiment_trends(parent_asin, feedback, feature_df, recurring_features):
    _section_title("Sentiment Trends Over Time")
    st.caption(
        "Source: MongoDB feedback. The dashboard groups feedback mentions by UTC calendar period. "
        "The Spark analysis below uses stored review counts and ratings in fixed 90-day windows."
    )
    scope = st.radio("Trend Scope", ["Product-level", "Feature-level"], horizontal=True)
    if scope == "Feature-level":
        if recurring_features.empty:
            st.info("No recurring features are available for this product.")
            return

        feature = st.selectbox(
            "Select Feature",
            options=recurring_features["feature_normalized"].tolist(),
            key=f"trend_feature_{parent_asin}",
        )
        selected = feature_df.loc[feature_df["feature_normalized"].eq(feature)]
        mentions = selected.reindex(columns=["event_timestamp", "sentiment_label"]).itertuples(
            index=False, name=None
        )
    else:
        selected = feedback
        mentions = (
            (row.get("event_timestamp"), _normalize_sentiment(row.get("sentiment")))
            for row in feedback
        )

    interval = st.selectbox("Time Interval", ["Quarterly", "Monthly", "Weekly"])
    periods = _sentiment_trend_periods(mentions, interval)
    skipped = len(selected) - sum(period["total_feedback"] for period in periods)
    if skipped:
        st.caption(f"Excluded {skipped:,} mentions without a valid event timestamp.")
    if not periods:
        st.info("No dated feedback mentions are available for this selection.")
        return

    latest = periods[-1]
    st.markdown(
        f"**Latest positive feedback rate:** {latest['positive_rate']:.1%} "
        f"({latest['positive_feedback']:,} of {latest['total_feedback']:,} mentions)"
    )
    if len(periods) > 1:
        change = (latest["positive_rate"] - periods[0]["positive_rate"]) * 100
        st.caption(f"Change from first to latest observed period: {change:+.1f} percentage points.")

    chart = alt.Chart(pd.DataFrame(periods)).encode(
        x=alt.X("period_start:T", title="Period start (UTC)", scale=alt.Scale(type="utc"),
                axis=alt.Axis(format="%d %b %Y" if interval == "Weekly" else "%b %Y", labelOverlap=True)),
    )
    rate_axis = alt.Axis(format="%")
    rate_scale = alt.Scale(domain=[0, 1])
    line = (
        chart.transform_fold(["positive_rate", "negative_rate"], as_=["rate_type", "rate"])
        .transform_calculate(Sentiment="datum.rate_type === 'positive_rate' ? 'Positive' : 'Negative'")
        .mark_line(point=True)
        .encode(
            y=alt.Y("rate:Q", title="Share of feedback", scale=rate_scale, axis=rate_axis),
            color=alt.Color("Sentiment:N", scale=alt.Scale(domain=["Positive", "Negative"], range=[GREEN, RED])),
            detail="segment:N",
            order="period_start:T",
            tooltip=[
                alt.Tooltip("period_start_utc:N", title="Period start (UTC)"),
                alt.Tooltip("period_end_utc:N", title="Period end (UTC)"),
                alt.Tooltip("total_feedback:Q", title="Total feedback", format=",d"),
                alt.Tooltip("positive_feedback:Q", title="Positive feedback", format=",d"),
                alt.Tooltip("negative_feedback:Q", title="Negative feedback", format=",d"),
                alt.Tooltip("positive_rate:Q", title="Positive feedback rate", format=".1%"),
                alt.Tooltip("negative_rate:Q", title="Negative feedback rate", format=".1%"),
            ],
        )
    )
    labels = (
        chart.transform_calculate(label_rate="max(datum.positive_rate, datum.negative_rate)")
        .mark_text(dy=-10, color=GRAY)
        .encode(
            y=alt.Y("label_rate:Q", title="Share of feedback", scale=rate_scale, axis=rate_axis),
            text="sample_size:N",
        )
    )
    st.altair_chart((line + labels).properties(height=235), use_container_width=True)
    st.caption(
        "n is the number of feedback mentions in each observed period. "
        "Percentages use all dated mentions in the selected scope, including Neutral and Other."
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
        "Review counts by rating for the stored 90-day windows.",
    )
    st.caption(
        "Processing: Spark Structured Streaming · Window duration: 90 days · "
        "Configured watermark: 7 days · Source: MongoDB review_windows"
    )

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
        records = list(get_review_windows_collection().find({"parent_asin": parent_asin}, projection))
    except PyMongoError:
        st.warning("Stored review windows could not be loaded.")
        return

    windows = _prepare_review_windows(records, parent_asin)
    skipped = len(records) - len(windows)
    if skipped:
        st.warning(f"Skipped {skipped:,} invalid review window records.")
    if not windows:
        st.info("No valid Spark review windows are available for this product.")
        return

    window_data = pd.DataFrame(windows).rename(columns=RATING_WINDOW_FIELDS)
    rating_labels = list(RATING_WINDOW_FIELDS.values())
    domain_length = max(window["window_end"] for window in windows) - windows[0]["window_start"]
    if domain_length >= timedelta(days=365):
        time_axis = alt.Axis(format="%Y", tickCount=alt.TimeIntervalStep(interval="year", step=1))
    else:
        time_axis = alt.Axis(format="%b %Y", labelOverlap=True)
    chart = (
        alt.Chart(window_data)
        .transform_fold(rating_labels, as_=["Rating", "Rating Count"])
        .transform_stack(
            stack="Rating Count",
            groupby=["window_id"],
            offset="zero",
            sort=[alt.SortField("Rating", order="ascending")],
            as_=["segment_start", "segment_end"],
        )
        .mark_bar(orient="vertical")
        .encode(
            x=alt.X(
                "window_start:T",
                title="Review event time (UTC)",
                scale=alt.Scale(type="utc", nice=False),
                axis=time_axis,
            ),
            x2=alt.X2("window_end:T"),
            y=alt.Y("segment_end:Q", title="Review Count"),
            y2=alt.Y2("segment_start:Q"),
            color=alt.Color(
                "Rating:N",
                scale=alt.Scale(
                    domain=rating_labels,
                    range=["#CBD5E1", "#93C5FD", "#60A5FA", BLUE, DARK_BLUE],
                ),
                legend=alt.Legend(title="Rating"),
            ),
            tooltip=[
                alt.Tooltip("window_start_utc:N", title="Window start (UTC)"),
                alt.Tooltip("window_end_utc:N", title="Window end (UTC)"),
                alt.Tooltip("review_count:Q", title="Total reviews", format=",d"),
                *[alt.Tooltip(f"{label}:Q", format=",d") for label in rating_labels],
            ],
        )
        .properties(height=300)
    )

    st.altair_chart(chart, use_container_width=True)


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

    product_image = _get_product_image(product)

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

    st.markdown("## Product Overview")

    # No image placeholder: keep the product overview content full-width.
    st.html(
        f"""
        <div class="product-header">
            <div class="product-title">{html.escape(product_title)}</div>
            <div style="color:{GRAY};font-size:14px;">
                {html.escape(brand)} · {html.escape(product_type)}
            </div>
            <div class="product-id">
                Product ID: {html.escape(str(parent_asin))}
            </div>
            <div class="product-description">
                {html.escape(description)}
            </div>
        </div>
        """
    )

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

    _render_metric_cards([
        ("Average Rating", f"{average_rating:.2f}/5" if average_rating is not None else "N/A", None),
        ("Total Reviews", len(reviews), None),
        ("Total Feedback", len(feedback), None),
        ("Distinct Customers", distinct_customers, None),
        ("Extracted Feature Opinions", len(feature_df), None),
        (
            "Recurring Features",
            len(recurring_features),
            "Only features with at least two feedback mentions are displayed.",
        ),
    ])
    _render_product_sentiment_overview(parent_asin, feedback, feature_df)

    # --------------------------------------------------------
    # RATING DISTRIBUTION
    # --------------------------------------------------------

    _section_title(
        "Rating Overview",
        "Distribution of customer ratings for this product.",
    )

    if not ratings.empty:
        rating_distribution = (
            ratings.value_counts()
            .sort_index()
            .reindex([1, 2, 3, 4, 5], fill_value=0)
            .rename_axis("Rating")
            .reset_index(name="Reviews")
        )

        rating_distribution["Rating"] = (
            rating_distribution["Rating"].astype(int).astype(str) + " Star"
        )

        rating_chart = (
            alt.Chart(rating_distribution)
            .mark_bar(color=BLUE, cornerRadiusEnd=5)
            .encode(
                x=alt.X("Rating:N", sort=["1 Star", "2 Star", "3 Star", "4 Star", "5 Star"]),
                y=alt.Y("Reviews:Q", title="Number of Reviews"),
                tooltip=["Rating", "Reviews"],
            )
            .properties(height=300)
        )

        st.altair_chart(rating_chart, use_container_width=True)
    else:
        st.info("Rating data is not available in the current review schema.")

    st.divider()

    # --------------------------------------------------------
    # FEATURE SENTIMENT ANALYSIS
    # --------------------------------------------------------

    _render_feature_sentiment(recurring_features)

    st.divider()

    # --------------------------------------------------------
    # FEATURE IMPORTANCE AND CUSTOMER INTEREST
    # --------------------------------------------------------

    _render_feature_importance(recurring_features)

    st.divider()

    _render_sentiment_trends(parent_asin, feedback, feature_df, recurring_features)

    st.divider()

    # --------------------------------------------------------
    # SPARK EVENT-TIME ANALYSIS
    # --------------------------------------------------------

    _render_review_activity(parent_asin)

    st.divider()

    # --------------------------------------------------------
    # AI PRODUCT REPORT
    # --------------------------------------------------------

    _section_title("AI Product Report")

    render_llm_reports(parent_asin)

    st.divider()

    # --------------------------------------------------------
    # CMS & HLL ANALYTICS
    # --------------------------------------------------------

    render_analytics()
