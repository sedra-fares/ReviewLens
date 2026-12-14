
from io import BytesIO

import altair as alt
import pandas as pd
import streamlit as st

from gridfs import GridFSBucket
from db import get_database


ACTUAL_COLOR = "#315B91"
ESTIMATED_COLOR = "#A5BBD4"


# ============================================================
# MONGODB GRIDFS DATA LOADING
# ============================================================

@st.cache_data(ttl=60, show_spinner=False)
def load_analytics_data(analytics_name):

    db = get_database()
    bucket = GridFSBucket(db)

    files = db["fs.files"].find(
        {
            "metadata.analytics_name": analytics_name,
            "metadata.relative_path": {"$exists": True},
            "filename": {"$regex": r"\.csv$", "$options": "i"},
        }
    ).sort("uploadDate", -1)

    latest_files = {}

    for file in files:
        path = file.get("metadata", {}).get("relative_path")

        if not path:
            continue

        if "evaluation_metrics" in path.split("/"):
            continue

        if path not in latest_files:
            latest_files[path] = file["_id"]

    frames = []

    for file_id in latest_files.values():
        with bucket.open_download_stream(file_id) as stream:
            raw = stream.read()

        frame = pd.read_csv(
            BytesIO(raw),
            dtype={"parent_asin": str},
        )

        frames.append(frame)

    if not frames:
        return pd.DataFrame()

    return pd.concat(frames, ignore_index=True)


# ============================================================
# PRODUCT FILTERING
# ============================================================

def get_product_data(analytics_name, parent_asin):

    data = load_analytics_data(analytics_name)

    if data.empty or "parent_asin" not in data.columns:
        return pd.DataFrame()

    return data[
        data["parent_asin"] == str(parent_asin)
        ].copy()


# ============================================================
# ERROR CALCULATION
# ============================================================

def calculate_errors(data, actual_col, estimated_col):

    data = data.copy()

    data["absolute_error"] = (
            data[estimated_col] - data[actual_col]
    ).abs()

    data["relative_error_pct"] = (
                                         data["absolute_error"]
                                         / data[actual_col].where(data[actual_col] > 0)
                                 ) * 100

    return data


# ============================================================
# METRIC CARDS
# ============================================================

def render_accuracy_metrics(data):

    mre = data["relative_error_pct"].mean()
    max_error = data["absolute_error"].max()

    mre_text = f"{mre:.2f}%" if pd.notna(mre) else "N/A"

    st.markdown(
        f"""
        <div class="rl-approx-metrics">
            <div class="rl-approx-metric">
                <div class="rl-approx-label">
                    Mean Relative Error
                </div>
                <div class="rl-approx-value">
                    {mre_text}
                </div>
            </div>
            <div class="rl-approx-metric">
                <div class="rl-approx-label">
                    Max Absolute Error
                </div>
                <div class="rl-approx-value">
                    {max_error:,.0f}
                </div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


# ============================================================
# COMPARISON CHART
# ============================================================

def render_comparison_chart(
        data,
        label_col,
        actual_col,
        estimated_col,
        axis_title,
):

    order = data[label_col].tolist()

    chart_data = data[
        [label_col, actual_col, estimated_col]
    ].rename(
        columns={
            actual_col: "Actual",
            estimated_col: "Estimated",
        }
    )

    chart_data = chart_data.melt(
        id_vars=[label_col],
        var_name="Method",
        value_name="Count",
    )

    base = alt.Chart(chart_data).encode(
        y=alt.Y(
            f"{label_col}:N",
            title=None,
            sort=order,
            axis=alt.Axis(
                labelLimit=160,
                labelFontSize=11,
            ),
        ),
        yOffset=alt.YOffset(
            "Method:N",
            sort=["Actual", "Estimated"],
        ),
        x=alt.X(
            "Count:Q",
            title=axis_title,
            scale=alt.Scale(zero=True),
            axis=alt.Axis(
                grid=True,
                tickMinStep=1,
            ),
        ),
        color=alt.Color(
            "Method:N",
            scale=alt.Scale(
                domain=["Actual", "Estimated"],
                range=[ACTUAL_COLOR, ESTIMATED_COLOR],
            ),
            legend=alt.Legend(
                title=None,
                orient="top",
                direction="horizontal",
            ),
        ),
        tooltip=[
            alt.Tooltip(
                f"{label_col}:N",
                title="Group",
            ),
            alt.Tooltip("Method:N"),
            alt.Tooltip("Count:Q", format=",.0f"),
        ],
    )

    bars = base.mark_bar(
        cornerRadiusEnd=3,
        size=13,
    )

    labels = base.mark_text(
        align="left",
        dx=4,
        fontSize=11,
    ).encode(
        text=alt.Text("Count:Q", format=",.0f"),
        color=alt.value("#334155"),
    )

    chart = (
        (bars + labels)
        .properties(height=260, padding={"right": 35})
        .configure_view(strokeOpacity=0)
        .configure_axis(
            gridColor="#E8EEF5",
            domainColor="#E2E8F0",
            labelColor="#64748B",
            titleColor="#64748B",
            titleFontSize=11,
        )
    )

    st.altair_chart(
        chart,
        use_container_width=True,
    )


# ============================================================
# DYNAMIC INSIGHTS
# ============================================================

def render_accuracy_insight(data, algorithm):

    mre = data["relative_error_pct"].mean()
    total = len(data)

    exact_matches = int(
        (data["absolute_error"] == 0).sum()
    )

    if pd.isna(mre):
        insight = (
            f"{algorithm} relative error is unavailable "
            "because the exact counts are zero."
        )

    elif exact_matches == total:
        insight = (
            f"{algorithm} matched the exact counts "
            f"for all {total} displayed groups."
        )

    else:
        insight = (
            f"{algorithm} produced a mean relative error "
            f"of {mre:.2f}% across {total} displayed groups. "
            f"{exact_matches} groups matched the exact count."
        )

    st.markdown(
        f"""
        <div class="rl-approx-insight">
            <div class="rl-approx-insight-title">
                Key Insight
            </div>
            <div>{insight}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


# ============================================================
# COUNT-MIN SKETCH
# ============================================================

def render_cms(parent_asin):

    with st.container(border=True, key="cms_accuracy_card"):

        st.markdown(
            '<div class="rl-approx-title">'
            'Count-Min Sketch (CMS)</div>',
            unsafe_allow_html=True,
        )

        st.caption("Actual vs. estimated feature frequencies")

        data = get_product_data(
            "cms_feedback_results",
            parent_asin,
        )

        required = {
            "feature_normalized",
            "exact_feedback_count",
            "cms_estimated_count",
        }

        if data.empty or not required.issubset(data.columns):
            st.info("CMS results are not available for this product.")
            return

        # Combine sentiment groups into feature totals.
        features = (
            data.groupby(
                "feature_normalized",
                as_index=False,
            )[
                [
                    "exact_feedback_count",
                    "cms_estimated_count",
                ]
            ]
            .sum()
            .sort_values(
                "exact_feedback_count",
                ascending=False,
            )
            .head(5)
        )

        features = calculate_errors(
            features,
            "exact_feedback_count",
            "cms_estimated_count",
        )

        render_accuracy_metrics(features)

        render_comparison_chart(
            features,
            label_col="feature_normalized",
            actual_col="exact_feedback_count",
            estimated_col="cms_estimated_count",
            axis_title="Feature mentions",
        )

        st.caption(
            "Evaluation based on the five most-mentioned features."
        )

        render_accuracy_insight(features, "CMS")

        st.caption("CMS ε: 0.001 · Configured confidence: 99%")


# ============================================================
# HYPERLOGLOG
# ============================================================

def render_hll(parent_asin):

    with st.container(border=True, key="hll_accuracy_card"):

        st.markdown(
            '<div class="rl-approx-title">'
            'HyperLogLog (HLL)</div>',
            unsafe_allow_html=True,
        )

        st.caption("Actual vs. estimated distinct customers")

        data = get_product_data(
            "hll_feature_feedback",
            parent_asin,
        )

        required = {
            "feature_normalized",
            "sentiment",
            "exact_distinct_users",
            "hll_estimated_users",
        }

        if data.empty or not required.issubset(data.columns):
            st.info("HLL results are not available for this product.")
            return

        # Keep distinct-user groups separate.
        # Never sum distinct counts across sentiment groups.
        data["feedback_group"] = (
                data["feature_normalized"].astype(str)
                + " · "
                + data["sentiment"].astype(str).str.title()
        )

        groups = (
            data.sort_values(
                "exact_distinct_users",
                ascending=False,
            )
            .head(5)
            .copy()
        )

        groups = calculate_errors(
            groups,
            "exact_distinct_users",
            "hll_estimated_users",
        )

        render_accuracy_metrics(groups)

        render_comparison_chart(
            groups,
            label_col="feedback_group",
            actual_col="exact_distinct_users",
            estimated_col="hll_estimated_users",
            axis_title="Distinct customers",
        )

        st.caption(
            "Evaluation based on the five largest feature-sentiment groups."
        )

        render_accuracy_insight(groups, "HLL")

        st.caption("Configured relative standard deviation: 5%")


# ============================================================
# MAIN ANALYTICS SECTION
# ============================================================

def render_analytics(parent_asin):

    st.markdown(
        '<div class="rl-approx-section-title">'
        'Approximate Analytics & Accuracy</div>',
        unsafe_allow_html=True,
    )

    st.caption(
        "Compare probabilistic estimates with exact Spark computations."
    )

    cms_col, hll_col = st.columns(2, gap="medium")

    with cms_col:
        try:
            render_cms(parent_asin)
        except Exception as error:
            st.warning(f"Unable to load CMS analytics: {error}")

    with hll_col:
        try:
            render_hll(parent_asin)
        except Exception as error:
            st.warning(f"Unable to load HLL analytics: {error}")