import streamlit as st

from db import get_database


# ============================================================
# CONFIGURATION
# ============================================================

REPORT_COLLECTION = "feature_reports"


# ============================================================
# FETCH PRODUCT REPORTS
# ============================================================

def fetch_product_reports(parent_asin: str) -> list[dict]:
    """Fetch LLM reports for a specific product."""

    database = get_database()
    collection = database[REPORT_COLLECTION]

    projection = {
        "_id": 0,
        "parent_asin": 1,
        "feature_normalized": 1,
        "positive_summary": 1,
        "negative_summary": 1,
        "recommendations": 1,
        "statistics": 1,
        "version": 1,
        "generated_at": 1,
        "submitted_feedback_ids": 1,
        "analyzed_feedback_ids": 1,
        "new_issue_ids": 1,
    }

    cursor = collection.find(
        {"parent_asin": parent_asin},
        projection,
    ).sort("version", -1)

    return list(cursor)


# ============================================================
# HELPERS
# ============================================================

def _safe_int(value) -> int:
    """Convert MongoDB numeric values safely to int."""

    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _get_statistics(report: dict) -> dict:
    statistics = report.get("statistics") or {}

    positive = _safe_int(statistics.get("positive_count"))
    negative = _safe_int(statistics.get("negative_count"))
    neutral = _safe_int(statistics.get("neutral_count"))

    total = positive + negative + neutral

    positive_percentage = (
        (positive / total) * 100 if total else 0
    )

    negative_percentage = (
        (negative / total) * 100 if total else 0
    )

    neutral_percentage = (
        (neutral / total) * 100 if total else 0
    )

    return {
        "positive": positive,
        "negative": negative,
        "neutral": neutral,
        "total": total,
        "positive_percentage": positive_percentage,
        "negative_percentage": negative_percentage,
        "neutral_percentage": neutral_percentage,
    }


# ============================================================
# GENERAL PRODUCT FEEDBACK DESIGN
# ============================================================

def _render_general_feedback(report: dict):
    """Render overall product feedback in one bordered card."""

    statistics = _get_statistics(report)

    positive_percentage = statistics["positive_percentage"]
    negative_percentage = statistics["negative_percentage"]
    neutral_percentage = statistics["neutral_percentage"]
    total = statistics["total"]

    # --------------------------------------------------------
    # FEEDBACK CARD STYLING
    # --------------------------------------------------------

    st.html(
        """
        <style>
        .feedback-bar {
            display: flex;
            width: 100%;
            height: 40px;
            border-radius: 12px;
            overflow: hidden;
            margin: 8px 0 24px;
        }
        .feedback-positive {
            background-color: #16A34A;
            color: white;
            display: flex;
            align-items: center;
            justify-content: center;
            font-weight: 600;
            font-size: 16px;
            min-width: 0;
        }
        .feedback-negative {
            background-color: #DC2626;
            color: white;
            display: flex;
            align-items: center;
            justify-content: center;
            font-weight: 600;
            font-size: 16px;
            min-width: 0;
        }
        .feedback-section-title {
            color: #1D4ED8;
            font-size: 17px;
            font-weight: 700;
            margin-top: 20px;
            margin-bottom: 10px;
        }
        .feedback-text {
            color: #334155;
            font-size: 15px;
            line-height: 1.8;
            background: #F8FAFF;
            border: 1px solid #E7EEF9;
            border-radius: 12px;
            padding: 14px 16px;
        }
        .feedback-footer {
            color: #64748B;
            font-size: 13px;
            margin-top: 20px;
            padding-top: 12px;
            border-top: 1px solid #E7EEF9;
        }
        </style>
        """
    )

    # All general feedback content is kept inside one Streamlit card.
    with st.container(border=True):

        # ----------------------------------------------------
        # POSITIVE / NEGATIVE FEEDBACK BAR
        # ----------------------------------------------------

        st.html(
            f"""
            <div class="feedback-section-title">
                Overall Sentiment Distribution
            </div>
            <div class="feedback-bar">
                <div class="feedback-positive"
                     style="width: {positive_percentage:.2f}%;">
                    {positive_percentage:.0f}% Positive
                </div>
                <div class="feedback-negative"
                     style="width: {negative_percentage:.2f}%;">
                    {negative_percentage:.0f}% Negative
                </div>
            </div>
            """
        )

        # ----------------------------------------------------
        # POSITIVE SUMMARY
        # ----------------------------------------------------

        st.html(
            '<div class="feedback-section-title">General positive feedback</div>'
        )

        positive_summary = report.get("positive_summary")

        if positive_summary:
            st.html(f'<div class="feedback-text">{positive_summary}</div>')
        else:
            st.info("No positive summary available.")

        # ----------------------------------------------------
        # NEGATIVE SUMMARY
        # ----------------------------------------------------

        st.html(
            '<div class="feedback-section-title">General negative feedback</div>'
        )

        negative_summary = report.get("negative_summary")

        if negative_summary:
            st.html(f'<div class="feedback-text">{negative_summary}</div>')
        else:
            st.info("No negative summary available.")

        # ----------------------------------------------------
        # RECOMMENDATIONS
        # ----------------------------------------------------

        recommendations = report.get("recommendations") or []

        if recommendations:
            st.html(
                '<div class="feedback-section-title">Recommendations</div>'
            )

            if isinstance(recommendations, list):
                for recommendation in recommendations:
                    st.markdown(f"- {recommendation}")
            else:
                st.write(recommendations)

        # ----------------------------------------------------
        # FOOTER
        # ----------------------------------------------------

        st.html(
            f"""
            <div class="feedback-footer">
                Based on {total} analyzed feedback records.
                Neutral: {neutral_percentage:.0f}%.
            </div>
            """
        )


# ============================================================
# FEATURE REPORT DESIGN
# ============================================================

def _render_feature_report(report: dict):
    """Render feature-specific LLM report in a clean white/blue card."""

    feature = report.get("feature_normalized", "Unknown Feature")
    statistics = _get_statistics(report)

    st.html(
        """
        <style>
        .feature-report-title { color: #17365D; font-size: 21px; font-weight: 750; margin: 4px 0 16px; }
        .report-section-label { color: #1D4ED8; font-size: 15px; font-weight: 700; margin: 18px 0 8px; }
        .report-summary { background: #F8FAFF; border: 1px solid #E4ECF8; border-radius: 12px; padding: 14px 16px; color: #334155; line-height: 1.75; }
        </style>
        """
    )

    with st.container(border=True):
        st.html(f'<div class="feature-report-title">{feature}</div>')

        col1, col2, col3 = st.columns(3)
        col1.metric("Positive", f'{statistics["positive_percentage"]:.0f}%', f'{statistics["positive"]} feedback')
        col2.metric("Negative", f'{statistics["negative_percentage"]:.0f}%', f'{statistics["negative"]} feedback')
        col3.metric("Total Feedback", statistics["total"])

        positive_summary = report.get("positive_summary")
        if positive_summary:
            st.html('<div class="report-section-label">Positive Summary</div>')
            st.html(f'<div class="report-summary">{positive_summary}</div>')

        negative_summary = report.get("negative_summary")
        if negative_summary:
            st.html('<div class="report-section-label">Negative Summary</div>')
            st.html(f'<div class="report-summary">{negative_summary}</div>')

        recommendations = report.get("recommendations") or []
        if recommendations:
            st.html('<div class="report-section-label">Recommendations</div>')
            if isinstance(recommendations, list):
                for recommendation in recommendations:
                    st.markdown(f"- {recommendation}")
            else:
                st.write(recommendations)


# ============================================================
# LLM REPORTS SECTION
# ============================================================

def render_llm_reports(parent_asin: str):
    """Render overall and feature-level LLM reports."""

    st.html(
        """
        <style>
        div[data-testid="stExpander"] { border: 1px solid #DCE7F5; border-radius: 14px; }
        div[data-testid="stMetric"] { background: #F8FAFF; border: 1px solid #E5EDF8; padding: 12px; border-radius: 12px; }
        </style>
        """
    )
    reports = fetch_product_reports(parent_asin)

    if not reports:
        st.info(
            "No LLM reports are available for this product."
        )
        return

    # --------------------------------------------------------
    # SEPARATE OVERALL AND FEATURE REPORTS
    # --------------------------------------------------------

    overall_reports = [
        report
        for report in reports
        if report.get("feature_normalized") is None
    ]

    feature_reports = [
        report
        for report in reports
        if report.get("feature_normalized")
    ]

    # --------------------------------------------------------
    # OVERALL PRODUCT REPORT
    # --------------------------------------------------------

    if overall_reports:
        latest_overall_report = overall_reports[0]

        _render_general_feedback(
            latest_overall_report
        )
    else:
        st.info(
            "No overall product feedback report is available."
        )

    # --------------------------------------------------------
    # FEATURE REPORTS
    # --------------------------------------------------------

    if feature_reports:
        with st.expander(
            "Feature-level LLM Reports",
            expanded=False,
        ):
            feature_options = sorted(
                {
                    str(report["feature_normalized"])
                    for report in feature_reports
                }
            )

            selected_feature = st.selectbox(
                "Select Feature",
                options=feature_options,
                key=f"llm_feature_{parent_asin}",
            )

            selected_reports = [
                report
                for report in feature_reports
                if report.get("feature_normalized")
                == selected_feature
            ]

            if selected_reports:
                _render_feature_report(
                    selected_reports[0]
                )
