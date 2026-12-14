import html
from datetime import datetime, timezone

import streamlit as st
from pymongo.errors import PyMongoError

from db import get_database


REPORT_COLLECTION = "feature_reports"
ISSUE_COLLECTION = "issues"
SENTIMENT_FIELDS = ("positive_count", "negative_count", "neutral_count")


def _has_product_scope(document, parent_asin):
    return (
        document.get("parent_asin") == parent_asin
        and "feature_normalized" in document
        and document["feature_normalized"] is None
    )


def fetch_product_reports(parent_asin: str) -> list[dict]:
    """Read product-wide report versions for the selected catalog product."""
    collection = get_database()[REPORT_COLLECTION]
    return list(collection.find({
        "parent_asin": parent_asin,
        "feature_normalized": {"$type": "null"},
        "analyzed_feedback_ids": {"$exists": True},
    }))


def _nonblank_text(value):
    return isinstance(value, str) and bool(value.strip())


def _get_statistics(report):
    statistics = report.get("statistics")
    if not isinstance(statistics, dict):
        return None

    counts = [statistics.get(field) for field in SENTIMENT_FIELDS]
    if any(not isinstance(count, int) or isinstance(count, bool) or count < 0 for count in counts):
        return None
    return tuple(counts)


def _utc_timestamp(value):
    # PyMongo decodes BSON dates as naive UTC by default.
    return value.replace(tzinfo=timezone.utc) if value.utcoffset() is None else value.astimezone(timezone.utc)


def _valid_report_versions(reports, parent_asin):
    valid = []
    for report in reports:
        if not _has_product_scope(report, parent_asin):
            continue

        version = report.get("version")
        generated_at = report.get("generated_at")
        if (
            not isinstance(version, int) or isinstance(version, bool) or version < 1
            or not isinstance(generated_at, datetime)
        ):
            continue

        counts = _get_statistics(report)
        analyzed = report.get("analyzed_feedback_ids")
        submitted = report.get("submitted_feedback_ids")
        if counts is None or any(
            not isinstance(ids, list) or not all(_nonblank_text(value) for value in ids)
            for ids in (analyzed, submitted)
        ):
            continue

        snapshot_ids = set(analyzed)
        if sum(counts) != len(snapshot_ids) or not set(submitted).issubset(snapshot_ids):
            continue

        valid.append(report)

    ordered = sorted(
        valid,
        key=lambda report: (
            report["version"], _utc_timestamp(report["generated_at"]), str(report.get("_id", ""))
        ),
        reverse=True,
    )
    by_version = {}
    for report in ordered:
        by_version.setdefault(report["version"], report)
    return list(by_version.values())

def _render_report_text(title, value, unavailable):

    style = (
        "positive"
        if title == "Positive Summary"
        else "negative"
    )

    content = (
        value.strip()
        if _nonblank_text(value)
        else unavailable
    )

    st.html(
        f'<div class="rl-report-summary {style}">'
        f'<div class="rl-report-summary-title">'
        f'{html.escape(title)}'
        f'</div>'
        f'<div class="rl-report-summary-text">'
        f'{html.escape(content)}'
        f'</div>'
        f'</div>'
    )

def _render_recommendations(report):

    values = report.get("recommendations")

    items = (
        [value for value in values if _nonblank_text(value)]
        if isinstance(values, list)
        else []
    )

    st.html("""
        <div class="rl-report-section-title">
            Recommendations
        </div>
    """)

    if not items:
        st.caption("No recommendations are available.")
        return

    cards = []

    for index, value in enumerate(items, start=1):

        cards.append(f"""
            <div class="rl-recommendation-card">

                <div class="rl-recommendation-number">
                    {index}
                </div>

                <div class="rl-recommendation-text">
                    {html.escape(value)}
                </div>

            </div>
        """)

    st.html(
        '<div class="rl-recommendations">'
        + "".join(cards)
        + "</div>"
    )

def _render_detected_issues(report):
    title = "Initial Detected Issues" if report["version"] == 1 else "Newly Detected Issues"
    st.html(f'<div class="report-section-label">{title}</div>')
    st.caption(
        "AI-detected issues from sampled customer feedback. These reports have not been "
        "independently verified as product defects."
    )

    links = report.get("new_issue_ids")
    if not isinstance(links, list):
        st.caption("Issue links are unavailable for this report version.")
        return
    if not links:
        st.caption("0 valid linked issues. No issues were linked to this report version.")
        return

    issue_ids = list(dict.fromkeys(value for value in links if _nonblank_text(value)))
    parent_asin = report["parent_asin"]
    issues = []
    if issue_ids:
        try:
            issues = list(get_database()[ISSUE_COLLECTION].find(
                {
                    "_id": {"$in": issue_ids},
                    "parent_asin": parent_asin,
                    "feature_normalized": {"$type": "null"},
                },
                {"parent_asin": 1, "feature_normalized": 1, "name": 1, "description": 1},
            ))
        except PyMongoError:
            st.warning("Linked issues could not be loaded.")
            return

    requested_ids = set(issue_ids)
    by_id = {
        issue["_id"]: issue for issue in issues
        if _has_product_scope(issue, parent_asin)
        and _nonblank_text(issue.get("_id")) and issue["_id"] in requested_ids
        and _nonblank_text(issue.get("name")) and _nonblank_text(issue.get("description"))
    }
    ordered_issues = [by_id[issue_id] for issue_id in issue_ids if issue_id in by_id]
    st.caption(f"{len(ordered_issues):,} valid linked issues in version {report['version']}.")
    if len(by_id) != len(issue_ids) or not all(_nonblank_text(value) for value in links):
        st.caption("Some linked issues are unavailable.")

    state_key = f"issues_expanded_{parent_asin}_{report['version']}"
    expanded = st.session_state.get(state_key, False)
    displayed = ordered_issues if expanded else ordered_issues[:3]
    if displayed:
        cards = []
        for issue in displayed:
            label = issue["name"].replace("_", " ").title()
            cards.append(
                f'<div class="report-issue-card"><strong>{html.escape(label)}</strong>'
                f'<span class="report-issue-description">{html.escape(issue["description"])}</span></div>'
            )
        st.html('<div class="report-issues">' + "".join(cards) + "</div>")
    if len(ordered_issues) > 3:
        st.button(
            "Show Less" if expanded else f"Show More ({len(ordered_issues) - 3})",
            key=f"{state_key}_toggle",
            on_click=st.session_state.__setitem__,
            args=(state_key, not expanded),
        )

def _render_snapshot_statistics(counts):

    total = sum(counts)

    labels = ("Positive", "Negative", "Neutral")
    styles = ("positive", "negative", "neutral")

    cards = []

    for label, style, count in zip(
            labels,
            styles,
            counts,
    ):

        percentage = (
            f"{count / total:.1%}"
            if total
            else "N/A"
        )

        cards.append(f"""
            <div class="rl-report-sentiment {style}">

                <div class="rl-report-sentiment-label">
                    {label}
                </div>

                <div class="rl-report-sentiment-value">
                    {percentage}
                </div>

                <div class="rl-report-sentiment-count">
                    {count:,} feedback mentions
                </div>

            </div>
        """)

    st.html(
        '<div class="rl-report-section-title">'
        'Snapshot Sentiment'
        '</div>'
        '<div class="rl-report-sentiment-grid">'
        + "".join(cards)
        + "</div>"
    )

def _render_general_feedback(report, cumulative_submitted):

    counts = _get_statistics(report)
    total = sum(counts)

    generated_at = _utc_timestamp(
        report["generated_at"]
    ).strftime("%d %b %Y · %H:%M UTC")

    submitted = len(set(report["submitted_feedback_ids"]))

    with st.container(
            border=True,
            key="ai_product_report_card",
    ):

        # REPORT HEADER

        st.html(f"""
            <div class="rl-report-header">
                <div>
                    <div class="rl-report-title">
                        Customer Feedback Report
                    </div>
                    <div class="rl-report-date">
                        Generated {generated_at}
                    </div>
                </div>

                <span class="rl-report-version">
                    Version {report["version"]}
                </span>
            </div>
        """)

        # REPORT STATISTICS

        st.html(f"""
            <div class="rl-trend-metrics">

                <div class="rl-trend-metric">
                    <div class="rl-trend-label">
                        Full Feedback Snapshot
                    </div>
                    <div class="rl-trend-value">
                        {total:,}
                    </div>
                    <div class="rl-trend-description">
                        Feedback represented in statistics
                    </div>
                </div>

                <div class="rl-trend-metric">
                    <div class="rl-trend-label">
                        Submitted This Version
                    </div>
                    <div class="rl-trend-value">
                        {submitted:,}
                    </div>
                    <div class="rl-trend-description">
                        Feedback submitted to the AI
                    </div>
                </div>

                <div class="rl-trend-metric">
                    <div class="rl-trend-label">
                        Cumulative Submitted
                    </div>
                    <div class="rl-trend-value">
                        {cumulative_submitted:,}
                    </div>
                    <div class="rl-trend-description">
                        Distinct feedback across valid versions
                    </div>
                </div>

            </div>
        """)

        # SENTIMENT STATISTICS

        _render_snapshot_statistics(counts)

        st.caption(
            "Statistics represent the full feedback snapshot. "
            "AI insights are based on sampled feedback and, "
            "where applicable, previous report context."
        )

        st.divider()

        # CUSTOMER HIGHLIGHTS

        st.html("""
            <div class="rl-report-section-title">
                Customer Highlights
            </div>
        """)

        positive_col, negative_col = st.columns(
            2,
            gap="medium",
        )

        with positive_col:
            _render_report_text(
                "Positive Summary",
                report.get("positive_summary"),
                "No positive summary is available.",
            )

        with negative_col:
            _render_report_text(
                "Negative Summary",
                report.get("negative_summary"),
                "No negative summary is available.",
            )

        st.divider()

        # DETECTED ISSUES

        _render_detected_issues(report)

        st.divider()

        # RECOMMENDATIONS

        _render_recommendations(report)

def _render_feature_report(report: dict):
    """Render a stored feature report when feature reports are enabled."""
    feature = report.get("feature_normalized")
    counts = _get_statistics(report)
    if not _nonblank_text(feature) or counts is None:
        st.info("This feature report is unavailable.")
        return

    with st.container(border=True):
        st.html(f'<div class="report-section-label">{html.escape(feature)}</div>')
        _render_snapshot_statistics(counts)
        _render_report_text("Positive Summary", report.get("positive_summary"), "No positive summary is available.")
        _render_report_text("Negative Summary", report.get("negative_summary"), "No negative summary is available.")
        _render_recommendations(report)


def render_llm_reports(parent_asin: str):
    """Render the latest valid product-wide report and its linked issues."""
    try:
        reports = fetch_product_reports(parent_asin)
    except PyMongoError:
        st.warning("AI product reports could not be loaded.")
        return

    versions = _valid_report_versions(reports, parent_asin)
    if not versions:
        st.info("No valid AI product report is available for this product.")
        return

    cumulative_ids = {
        feedback_id for report in versions for feedback_id in report["submitted_feedback_ids"]
    }
    _render_general_feedback(versions[0], len(cumulative_ids))
