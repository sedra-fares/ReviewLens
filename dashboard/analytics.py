from pathlib import Path
from io import BytesIO

from gridfs import GridFSBucket
from db import get_database

import altair as alt
import pandas as pd
import streamlit as st


# ============================================================
# PATHS
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent
ANALYTICS_DIR = PROJECT_ROOT / "data" / "analytics"


# ============================================================
# FILE DISCOVERY
# ============================================================

def get_csv_files(folder: Path) -> list[Path]:
    """Return valid CSV output files, excluding Spark system files."""

    if not folder.exists():
        return []

    return sorted(
        path
        for path in folder.rglob("*.csv")
        if path.is_file()
        and not path.name.startswith(".")
        and not path.name.startswith("_")
        and ".crc" not in path.name.lower()
    )


# ============================================================
# DATA LOADING
# ============================================================

@st.cache_data
def load_csv(file_path: str) -> pd.DataFrame:
    """Load a CSV output file."""

    try:
        return pd.read_csv(file_path)
    except Exception as error:
        st.warning(f"Could not load {Path(file_path).name}: {error}")
        return pd.DataFrame()

@st.cache_data
def load_csv_from_gridfs(relative_path: str) -> pd.DataFrame:
    """Load a CSV file stored in MongoDB Atlas GridFS."""

    try:
        db = get_database()
        bucket = GridFSBucket(db)

        file_doc = db["fs.files"].find_one(
            {"metadata.relative_path": relative_path},
            sort=[("uploadDate", -1)],
        )

        if not file_doc:
            st.warning(f"CSV file not found in MongoDB: {relative_path}")
            return pd.DataFrame()

        file_bytes = bucket.open_download_stream(file_doc["_id"]).read()

        return pd.read_csv(BytesIO(file_bytes))

    except Exception as error:
        st.warning(f"Could not load CSV from MongoDB: {error}")
        return pd.DataFrame()
# ============================================================
# CHART HELPERS
# ============================================================

def render_results_chart(data: pd.DataFrame, chart_title: str):
    """
    Render a chart from result data without changing the underlying data.
    Uses the first suitable categorical column as the chart dimension and
    numeric columns as measures.
    """

    if data.empty:
        return

    numeric_columns = data.select_dtypes(include="number").columns.tolist()

    if not numeric_columns:
        st.info("No numeric columns were found to visualize. The data table is available below.")
        return

    # Prefer a categorical column that can label the chart bars.
    categorical_columns = [
        column
        for column in data.columns
        if column not in numeric_columns
        and data[column].nunique(dropna=True) > 1
    ]

    if categorical_columns:
        dimension = categorical_columns[0]

        chart_data = data[[dimension] + numeric_columns].copy()
        chart_data[dimension] = chart_data[dimension].astype(str)

        # Keep charts readable if a result contains many rows.
        if len(chart_data) > 25:
            first_measure = numeric_columns[0]
            chart_data = (
                chart_data.sort_values(first_measure, ascending=False)
                .head(25)
            )

        chart_data = chart_data.melt(
            id_vars=[dimension],
            value_vars=numeric_columns,
            var_name="Metric",
            value_name="Value",
        )

        chart = (
            alt.Chart(chart_data)
            .mark_bar(
                cornerRadiusTopLeft=4,
                cornerRadiusTopRight=4,
                opacity=0.88,
            )
            .encode(
                x=alt.X(
                    f"{dimension}:N",
                    title=None,
                    sort="-y",
                    axis=alt.Axis(labelAngle=-35, labelLimit=180),
                ),
                y=alt.Y("Value:Q", title="Estimated value", axis=alt.Axis(grid=True)),
                color=alt.Color(
                    "Metric:N",
                    title="Metric",
                    scale=alt.Scale(scheme="blues"),
                ),
                tooltip=[
                    alt.Tooltip(f"{dimension}:N", title=dimension),
                    alt.Tooltip("Metric:N", title="Metric"),
                    alt.Tooltip("Value:Q", title="Value", format=",.3f"),
                ],
            )
            .properties(
                title=chart_title,
                height=360,
            )
            .configure_view(strokeOpacity=0, fill="#FFFFFF")
            .configure_title(
                fontSize=16,
                anchor="start",
                font="sans-serif",
            )
            .configure_axis(
                labelFontSize=11,
                titleFontSize=12,
                gridColor="#E8EEF5",
                domainColor="#D5DFEA",
                labelColor="#475569",
                titleColor="#334155",
            )
            .configure_legend(
                orient="top",
                labelFontSize=11,
                titleFontSize=11,
            )
        )

        st.altair_chart(chart, use_container_width=True)
        return

    # If no categorical dimension exists, visualize numeric columns by row.
    chart_data = data[numeric_columns].copy()
    chart_data.index = chart_data.index.astype(str)
    chart_data.index.name = "Record"

    st.bar_chart(chart_data, use_container_width=True)


# ============================================================
# DISPLAY HELPERS
# ============================================================

def _friendly_result_title(file_path: Path) -> str:
    """Create a readable display title without exposing raw file names."""
    title = file_path.stem.replace("_", " ").replace("-", " ").strip()
    return " ".join(word.capitalize() for word in title.split()) or "Analytics Result"


def display_results_folder(folder: Path, title: str):
    """Display results as readable dashboard sections, not filename expanders."""

    files = get_csv_files(folder)
    result_files = [
        path for path in files
        if "evaluation_metrics" not in path.relative_to(ANALYTICS_DIR).parts
    ]

    if not result_files:
        st.info(f"No result data is available for {title} yet.")
        return

    for file_path in result_files:
        relative_path = file_path.relative_to(ANALYTICS_DIR).as_posix()
        data = load_csv_from_gridfs(relative_path)

        if data.empty:
            st.info("A result set is currently empty.")
            continue

        # Friendly section label, independent of the raw path/name.
        st.markdown(f"#### {_friendly_result_title(file_path)}")

        metric_cols = st.columns(3)
        metric_cols[0].metric("Records analyzed", f"{len(data):,}")
        metric_cols[1].metric("Metrics available", f"{len(data.columns):,}")

        numeric_columns = data.select_dtypes(include="number").columns.tolist()
        metric_cols[2].metric("Numeric measures", f"{len(numeric_columns):,}")

        render_results_chart(
            data,
            chart_title=_friendly_result_title(file_path),
        )

        with st.expander("Explore underlying data", expanded=False):
            st.dataframe(data, use_container_width=True, hide_index=True)
            csv_data = data.to_csv(index=False).encode("utf-8")
            st.download_button(
                label="Download results",
                data=csv_data,
                file_name=file_path.name,
                mime="text/csv",
                key=f"download_{file_path}",
            )

        st.markdown(
            '<div class="analytics-section-spacer"></div>',
            unsafe_allow_html=True,
        )


# ============================================================
# EVALUATION METRICS
# ============================================================

def display_evaluation_metrics(folder: Path):
    """Display evaluation metrics associated with the results."""

    metrics_folder = folder / "evaluation_metrics"
    metrics_files = get_csv_files(metrics_folder)

    if not metrics_files:
        st.caption("No evaluation metrics available.")
        return

    st.markdown("#### Evaluation & Accuracy")

    for file_path in metrics_files:
        relative_path = file_path.relative_to(ANALYTICS_DIR).as_posix()
        data = load_csv_from_gridfs(relative_path)

        st.markdown(f"##### {_friendly_result_title(file_path)}")

        with st.container(border=True):
            if data.empty:
                st.info("No evaluation records available.")
                continue

            render_results_chart(
                data,
                chart_title=_friendly_result_title(file_path),
            )

            with st.expander("View evaluation details", expanded=False):
                st.dataframe(
                    data,
                    use_container_width=True,
                    hide_index=True,
                )


# ============================================================
# ANALYTICS SECTION
# ============================================================

def render_analytics_section(
    folder_name: str,
    title: str,
    description: str,
):
    """Render results and evaluation metrics for one analytics type."""

    folder = ANALYTICS_DIR / folder_name

    st.markdown(f"### {title}")
    st.caption(description)

    if not folder.exists():
        st.warning(f"Results folder not found: {folder_name}")
        return

    # Main result files
    display_results_folder(folder, title)

    st.divider()

    # Evaluation metrics
    display_evaluation_metrics(folder)


# ============================================================
# CMS DISPLAY
# ============================================================

def render_cms():

    cms_tab, feedback_tab = st.tabs(
        [
            "CMS Reviews",
            "CMS Feedback",
        ]
    )

    with cms_tab:
        render_analytics_section(
            folder_name="cms_results",
            title="Count-Min Sketch — Reviews",
            description=(
                "Frequency estimation of feature mentions "
                "in the review stream."
            ),
        )

    with feedback_tab:
        render_analytics_section(
            folder_name="cms_feedback_results",
            title="Count-Min Sketch — Feedback",
            description=(
                "Frequency estimation based on customer feedback records."
            ),
        )


# ============================================================
# HLL DISPLAY
# ============================================================

def render_hll():

    hll_tab, feedback_tab = st.tabs(
        [
            "HLL Reviews",
            "HLL Feedback",
        ]
    )

    with hll_tab:
        render_analytics_section(
            folder_name="hll_results",
            title="HyperLogLog — Reviews",
            description=(
                "Distinct-count estimation of entities "
                "in the review stream."
            ),
        )

    with feedback_tab:
        feedback_folder = ANALYTICS_DIR / "hll_feedback_results"

        st.markdown("### HyperLogLog — Feedback")
        st.caption(
            "Distinct-count estimation for customer feedback."
        )

        if not feedback_folder.exists():
            st.warning("HLL feedback results folder not found.")
        else:
            feature_tab, general_tab = st.tabs(
                [
                    "Feature Feedback",
                    "General Feedback",
                ]
            )

            with feature_tab:
                render_analytics_section(
                    folder_name="hll_feedback_results/feature_feedback",
                    title="HLL — Feature Feedback",
                    description=(
                        "Distinct-count estimation for feature-related feedback."
                    ),
                )

            with general_tab:
                render_analytics_section(
                    folder_name="hll_feedback_results/general_feedback",
                    title="HLL — General Feedback",
                    description=(
                        "Distinct-count estimation for general feedback."
                    ),
                )


# ============================================================
# MAIN ANALYTICS RENDERER
# ============================================================

def render_analytics():
    """Render CMS/HLL analytics with consistent white-and-blue dashboard styling."""

    st.html(
        """
        <style>
        [data-testid="stMetric"] {
            background: #FFFFFF;
            border: 1px solid #DCE8F7;
            border-radius: 14px;
            padding: 14px 16px;
            box-shadow: 0 2px 8px rgba(37, 99, 235, 0.05);
        }
        [data-testid="stMetricLabel"] { color: #475569; font-weight: 600; }
        [data-testid="stMetricValue"] { color: #1D4ED8; }
        [data-testid="stTabs"] button[role="tab"] {
            color: #1E40AF;
            font-weight: 600;
        }
        [data-testid="stTabs"] button[aria-selected="true"] {
            background: #EFF6FF;
            border-radius: 9px;
        }
        [data-testid="stExpander"] {
            border: 1px solid #DCE8F7;
            border-radius: 12px;
            background: #FFFFFF;
        }
        [data-testid="stVerticalBlockBorderWrapper"] {
            border-color: #DCE8F7 !important;
            border-radius: 16px !important;
            background: #FFFFFF;
            padding: 12px;
        }
        .analytics-section-spacer { height: 14px; }
        h3, h4, h5 { color: #17365D; }
        </style>
        """
    )

    cms_tab, hll_tab = st.tabs(
        [
            "Count-Min Sketch (CMS)",
            "HyperLogLog (HLL)",
        ]
    )

    with cms_tab:
        render_cms()

    with hll_tab:
        render_hll()