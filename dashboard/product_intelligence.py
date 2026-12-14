import html
import pandas as pd
import streamlit as st
import altair as alt

from analytics import render_analytics
from reports import render_llm_reports
from db import get_reviews_collection, get_feedback_collection


# ============================================================
# PRODUCT INTELLIGENCE PAGE
# ============================================================

BLUE = "#2563EB"
DARK_BLUE = "#172B4D"
LIGHT_BLUE = "#EFF6FF"
GREEN = "#16A34A"
RED = "#DC2626"
GRAY = "#64748B"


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


def _metric_card(label, value, description=None):
    description_html = (
        f'<div class="metric-description">{html.escape(str(description))}</div>'
        if description
        else ""
    )

    st.markdown(
        f"""
        <div class="metric-card">
            <div class="metric-label">{html.escape(str(label))}</div>
            <div class="metric-value">{html.escape(str(value))}</div>
            {description_html}
        </div>
        """,
        unsafe_allow_html=True,
    )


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
    if feedback_df.empty or "feature_normalized" not in feedback_df.columns:
        return pd.DataFrame()

    df = feedback_df.copy()

    df["feature_normalized"] = (
        df["feature_normalized"].fillna("").astype(str).str.strip()
    )

    df = df[df["feature_normalized"] != ""]

    if "feedback_type" in df.columns:
        allowed_types = ["feature", "feature_feedback"]
        df = df[
            df["feedback_type"]
            .fillna("")
            .astype(str)
            .str.lower()
            .isin(allowed_types)
        ]

    if "sentiment" in df.columns:
        df["sentiment_label"] = df["sentiment"].apply(_normalize_sentiment)
    else:
        df["sentiment_label"] = "Other"

    return df


def _render_feature_sentiment(feature_df):
    _section_title(
        "Feature-level Sentiment Analysis",
        "Explore customer sentiment for the most discussed product features.",
    )

    if feature_df.empty:
        st.info("No feature-level sentiment data is available.")
        return

    summary = (
        feature_df.groupby(["feature_normalized", "sentiment_label"])
        .size()
        .unstack(fill_value=0)
    )

    for sentiment in ["Positive", "Negative", "Neutral", "Other"]:
        if sentiment not in summary.columns:
            summary[sentiment] = 0

    summary["Total"] = summary[
        ["Positive", "Negative", "Neutral", "Other"]
    ].sum(axis=1)

    summary = summary.sort_values("Total", ascending=False)

    top_n = 10
    display_count = top_n

    if len(summary) > top_n:
        show_all = st.checkbox(
            f"Show More ({len(summary) - top_n} additional features)",
            key="feature_sentiment_show_more",
        )
        if show_all:
            display_count = len(summary)

    displayed = summary.head(display_count).reset_index()

    chart_df = displayed.melt(
        id_vars=["feature_normalized"],
        value_vars=["Positive", "Negative", "Neutral"],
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
                    domain=["Positive", "Negative", "Neutral"],
                    range=[GREEN, RED, GRAY],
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
        "Positive and negative mentions are shown separately."
    )


def _render_feature_importance(feature_df):
    _section_title(
        "Feature Importance and Customer Interest",
        "Features are ranked by how frequently customers mention them.",
    )

    if feature_df.empty:
        st.info("No feature mention data is available.")
        return

    counts = (
        feature_df["feature_normalized"]
        .value_counts()
        .rename_axis("Feature")
        .reset_index(name="Customer Mentions")
    )

    top_n = 10
    display_count = top_n

    if len(counts) > top_n:
        show_all = st.checkbox(
            f"Show More ({len(counts) - top_n} additional features)",
            key="feature_importance_show_more",
        )
        if show_all:
            display_count = len(counts)

    displayed = counts.head(display_count)

    chart = (
        alt.Chart(displayed)
        .mark_bar(color=BLUE, cornerRadiusEnd=4)
        .encode(
            x=alt.X("Customer Mentions:Q", title="Number of Mentions"),
            y=alt.Y("Feature:N", sort="-x", title="Feature"),
            tooltip=["Feature", "Customer Mentions"],
        )
        .properties(height=max(300, len(displayed) * 36))
    )

    st.altair_chart(chart, use_container_width=True)

    st.caption(
        "Customer interest is measured by the number of feedback records "
        "mentioning each feature. This is mention frequency, not a causal "
        "or statistical importance score."
    )


def _render_sentiment_trends(feedback_df, feature_df):
    _section_title(
        "Feature Sentiment Trends Over Time",
        "Analyze how customer sentiment changes over time for a feature or the product overall.",
    )

    if feedback_df.empty or "event_timestamp" not in feedback_df.columns:
        st.info("Timestamp data is not available for sentiment trends.")
        return

    trend_df = feedback_df.copy()

    trend_df["event_timestamp"] = pd.to_datetime(
        trend_df["event_timestamp"],
        errors="coerce",
        utc=True,
    )

    trend_df = trend_df.dropna(subset=["event_timestamp"])

    if trend_df.empty or "sentiment" not in trend_df.columns:
        st.info("Sentiment data is not available for trends.")
        return

    trend_df["sentiment_label"] = trend_df["sentiment"].apply(
        _normalize_sentiment
    )

    trend_df = trend_df[
        trend_df["sentiment_label"].isin(["Positive", "Negative", "Neutral"])
    ]

    if trend_df.empty:
        st.info("No valid sentiment records were found.")
        return

    trend_scope = st.radio(
        "Trend Scope",
        options=["Product-level", "Feature-level"],
        horizontal=True,
        key="trend_scope_selector",
    )

    if trend_scope == "Feature-level":
        if feature_df.empty:
            st.info("No normalized features are available.")
            return

        feature_options = (
            feature_df["feature_normalized"]
            .value_counts()
            .index.tolist()
        )

        selected_feature = st.selectbox(
            "Select Feature",
            options=feature_options,
            key="trend_feature_selector",
        )

        trend_df = trend_df[
            trend_df["feature_normalized"] == selected_feature
        ]

        chart_title = f"Sentiment Trends: {selected_feature}"

    else:
        chart_title = "Overall Product Sentiment Trends"

    interval = st.selectbox(
        "Time Interval",
        options=["Quarterly", "Monthly", "Weekly"],
        index=0,
        key="trend_interval_selector",
    )

    frequency_mapping = {
        "Quarterly": "Q",
        "Monthly": "M",
        "Weekly": "W",
    }

    trend_df["period"] = (
        trend_df["event_timestamp"]
        .dt.to_period(frequency_mapping[interval])
        .astype(str)
    )

    grouped = (
        trend_df.groupby(["period", "sentiment_label"])
        .size()
        .reset_index(name="Mentions")
    )

    if grouped.empty:
        st.info("No trend data is available for this selection.")
        return

    chart = (
        alt.Chart(grouped)
        .mark_line(point=alt.OverlayMarkDef(size=80), strokeWidth=3)
        .encode(
            x=alt.X(
                "period:N",
                sort=sorted(grouped["period"].unique()),
                title=interval,
                axis=alt.Axis(labelAngle=-35),
            ),
            y=alt.Y("Mentions:Q", title="Feedback Count"),
            color=alt.Color(
                "sentiment_label:N",
                scale=alt.Scale(
                    domain=["Positive", "Negative", "Neutral"],
                    range=[GREEN, RED, GRAY],
                ),
                legend=alt.Legend(title="Sentiment"),
            ),
            tooltip=["period", "sentiment_label", "Mentions"],
        )
        .properties(
            title=chart_title,
            height=400,
        )
    )

    st.altair_chart(chart, use_container_width=True)

    st.caption(
        "Quarterly aggregation is selected by default to reduce visual crowding. "
        "The chart uses stored feedback event timestamps."
    )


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
                "stars": 1,
                "overall": 1,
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

    review_ids = [
        review.get("review_id")
        for review in reviews
        if review.get("review_id")
    ]

    feedback = []

    if review_ids:
        feedback = list(
            feedback_collection.find(
                {"review_id": {"$in": review_ids}},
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

    reviews_df = pd.DataFrame(reviews)
    feedback_df = pd.DataFrame(feedback)

    feature_df = _prepare_feature_feedback(feedback_df)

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

        .metric-card {{
            background: #FFFFFF;
            border: 1px solid #DCE6F5;
            border-top: 4px solid {BLUE};
            border-radius: 12px;
            padding: 18px;
            min-height: 115px;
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
    st.markdown(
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
            """,
        unsafe_allow_html=True,
    )

    # --------------------------------------------------------
    # RATING AND PRODUCT METRICS
    # --------------------------------------------------------

    rating_field = None

    if not reviews_df.empty:
        for candidate in ["rating", "stars", "overall"]:
            if candidate in reviews_df.columns:
                rating_field = candidate
                break

    ratings = pd.Series(dtype=float)

    if rating_field:
        ratings = pd.to_numeric(
            reviews_df[rating_field],
            errors="coerce",
        ).dropna()

    average_rating = (
        float(ratings.mean())
        if not ratings.empty
        else None
    )

    distinct_customers = (
        reviews_df["user_id"].nunique()
        if not reviews_df.empty and "user_id" in reviews_df.columns
        else 0
    )

    feature_count = (
        feature_df["feature_normalized"].nunique()
        if not feature_df.empty
        else 0
    )

    positive_count = (
        int((feature_df["sentiment_label"] == "Positive").sum())
        if not feature_df.empty
        else 0
    )

    negative_count = (
        int((feature_df["sentiment_label"] == "Negative").sum())
        if not feature_df.empty
        else 0
    )

    metric_cols = st.columns(5)

    with metric_cols[0]:
        _metric_card("Average Rating", f"{average_rating:.2f}/5" if average_rating is not None else "N/A")

    with metric_cols[1]:
        _metric_card("Total Reviews", len(reviews))

    with metric_cols[2]:
        _metric_card("Total Feedback", len(feedback))

    with metric_cols[3]:
        _metric_card("Distinct Customers", distinct_customers)

    with metric_cols[4]:
        _metric_card("Features Identified", feature_count)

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

    _render_feature_sentiment(feature_df)

    st.divider()

    # --------------------------------------------------------
    # FEATURE IMPORTANCE AND CUSTOMER INTEREST
    # --------------------------------------------------------

    _render_feature_importance(feature_df)

    st.divider()

    # --------------------------------------------------------
    # SENTIMENT TRENDS
    # --------------------------------------------------------

    _render_sentiment_trends(feedback_df, feature_df)

    st.divider()

    # --------------------------------------------------------
    # GENERAL PRODUCT FEEDBACK
    # --------------------------------------------------------

    _section_title(
        "General Product Feedback",
        "Overall customer feedback that is not associated with a specific feature.",
    )

    render_llm_reports(parent_asin)

    st.divider()

    # --------------------------------------------------------
    # CMS & HLL ANALYTICS
    # --------------------------------------------------------

    render_analytics()
