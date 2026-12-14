from pathlib import Path
from io import BytesIO

import altair as alt
import pandas as pd
import streamlit as st
from bson import ObjectId
from gridfs import GridFSBucket
from db import get_database

PROJECT_ROOT = Path(__file__).resolve().parent.parent
ANALYTICS_DIR = PROJECT_ROOT / "data" / "analytics"


def get_csv_files(folder: Path) -> list[Path]:
    if not folder.exists():
        return []
    return sorted(p for p in folder.rglob("*.csv") if p.is_file()
                  and not p.name.startswith((".", "_")) and ".crc" not in p.name.lower())


@st.cache_data
def load_csv(file_path: str) -> pd.DataFrame:
    try:
        return pd.read_csv(file_path)
    except Exception as error:
        st.warning(f"Could not load {Path(file_path).name}: {error}")
        return pd.DataFrame()


@st.cache_data(ttl=60)
def get_gridfs_csv_files(analytics_name: str) -> list[dict]:
    """Discover latest CSV versions using metadata.analytics_name/path."""
    try:
        db = get_database()
        docs = db["fs.files"].find(
            {"metadata.analytics_name": analytics_name,
             "metadata.relative_path": {"$exists": True},
             "filename": {"$regex": r"\.csv$", "$options": "i"}},
            {"_id": 1, "filename": 1, "uploadDate": 1,
             "metadata.relative_path": 1},
        ).sort("uploadDate", -1)
        newest = {}
        for doc in docs:
            rel = doc.get("metadata", {}).get("relative_path")
            if rel and rel not in newest:
                newest[rel] = {"file_id": str(doc["_id"]),
                               "filename": doc.get("filename", Path(rel).name),
                               "relative_path": rel}
        return sorted(newest.values(), key=lambda x: x["relative_path"])
    except Exception as error:
        st.error(f"Could not discover GridFS analytics ({analytics_name}): {error}")
        return []


@st.cache_data(ttl=60)
def load_csv_from_gridfs(file_id: str) -> pd.DataFrame:
    try:
        bucket = GridFSBucket(get_database())
        raw = bucket.open_download_stream(ObjectId(file_id)).read()
        return pd.read_csv(BytesIO(raw))
    except Exception as error:
        st.warning(f"Could not load GridFS CSV ({file_id}): {error}")
        return pd.DataFrame()


def _friendly_result_title(file_path: Path) -> str:
    stem = file_path.stem.replace("_", " ").replace("-", " ").strip()
    return " ".join(word.capitalize() for word in stem.split()) or "Analytics Result"


def render_results_chart(data: pd.DataFrame, chart_title: str):
    if data.empty:
        return
    nums = data.select_dtypes(include="number").columns.tolist()
    if not nums:
        st.info("No numeric columns were found to visualize. The data table is available below.")
        return
    cats = [c for c in data.columns if c not in nums and data[c].nunique(dropna=True) > 1]
    if cats:
        dim = cats[0]
        chart_data = data[[dim] + nums].copy()
        chart_data[dim] = chart_data[dim].astype(str)
        if len(chart_data) > 25:
            chart_data = chart_data.sort_values(nums[0], ascending=False).head(25)
        chart_data = chart_data.melt(id_vars=[dim], value_vars=nums,
                                     var_name="Metric", value_name="Value")
        chart = (alt.Chart(chart_data).mark_bar(cornerRadiusTopLeft=4,
                    cornerRadiusTopRight=4, opacity=.88)
            .encode(x=alt.X(f"{dim}:N", title=None, sort="-y",
                            axis=alt.Axis(labelAngle=-35, labelLimit=180)),
                    y=alt.Y("Value:Q", title="Estimated value", axis=alt.Axis(grid=True)),
                    color=alt.Color("Metric:N", title="Metric", scale=alt.Scale(scheme="blues")),
                    tooltip=[alt.Tooltip(f"{dim}:N", title=dim),
                             alt.Tooltip("Metric:N", title="Metric"),
                             alt.Tooltip("Value:Q", title="Value", format=",.3f")])
            .properties(title=chart_title, height=360)
            .configure_view(strokeOpacity=0, fill="#FFFFFF")
            .configure_title(fontSize=16, anchor="start", font="sans-serif")
            .configure_axis(labelFontSize=11, titleFontSize=12, gridColor="#E8EEF5",
                            domainColor="#D5DFEA", labelColor="#475569", titleColor="#334155")
            .configure_legend(orient="top", labelFontSize=11, titleFontSize=11))
        st.altair_chart(chart, use_container_width=True)
    else:
        chart_data = data[nums].copy()
        chart_data.index = chart_data.index.astype(str)
        chart_data.index.name = "Record"
        st.bar_chart(chart_data, use_container_width=True)


def _render_table_download(data: pd.DataFrame, filename: str, key: str,
                           label: str = "Explore underlying data"):
    with st.expander(label, expanded=False):
        st.dataframe(data, use_container_width=True, hide_index=True)
        st.download_button("Download results", data.to_csv(index=False).encode("utf-8"),
                          file_name=Path(filename).name, mime="text/csv", key=key)


def display_results_folder(folder: Path, title: str):
    files = [p for p in get_csv_files(folder)
             if "evaluation_metrics" not in p.relative_to(ANALYTICS_DIR).parts]
    if not files:
        st.info(f"No result data is available for {title} yet.")
        return
    for path in files:
        data = load_csv(str(path))
        if data.empty:
            st.info("A result set is currently empty.")
            continue
        friendly = _friendly_result_title(path)
        st.markdown(f"#### {friendly}")
        cols = st.columns(3)
        cols[0].metric("Records analyzed", f"{len(data):,}")
        cols[1].metric("Metrics available", f"{len(data.columns):,}")
        cols[2].metric("Numeric measures", f"{len(data.select_dtypes(include='number').columns):,}")
        render_results_chart(data, friendly)
        _render_table_download(data, path.name, f"download_local_{path}")
        st.markdown('<div class="analytics-section-spacer"></div>', unsafe_allow_html=True)


def display_evaluation_metrics(folder: Path):
    paths = get_csv_files(folder / "evaluation_metrics")
    if not paths:
        st.caption("No evaluation metrics available.")
        return
    st.markdown("#### Evaluation & Accuracy")
    for path in paths:
        data = load_csv(str(path))
        friendly = _friendly_result_title(path)
        st.markdown(f"##### {friendly}")
        with st.container(border=True):
            if data.empty:
                st.info("No evaluation records available.")
                continue
            render_results_chart(data, friendly)
            with st.expander("View evaluation details", expanded=False):
                st.dataframe(data, use_container_width=True, hide_index=True)


def display_gridfs_analytics(analytics_name: str, title: str):
    files = get_gridfs_csv_files(analytics_name)
    if not files:
        st.info(f"No GridFS result data is available for {title} yet.")
        return
    evals = [x for x in files if "evaluation_metrics" in Path(x["relative_path"]).parts]
    results = [x for x in files if "evaluation_metrics" not in Path(x["relative_path"]).parts]
    if results:
        st.markdown("#### Results")
    for item in results:
        data = load_csv_from_gridfs(item["file_id"])
        if data.empty:
            st.info(f"Result file is empty or unreadable: {item['filename']}")
            continue
        friendly = _friendly_result_title(Path(item["relative_path"]))
        st.markdown(f"##### {friendly}")
        cols = st.columns(3)
        cols[0].metric("Records analyzed", f"{len(data):,}")
        cols[1].metric("Metrics available", f"{len(data.columns):,}")
        cols[2].metric("Numeric measures", f"{len(data.select_dtypes(include='number').columns):,}")
        render_results_chart(data, friendly)
        _render_table_download(data, item["filename"],
                               f"download_gridfs_{analytics_name}_{item['file_id']}")
    st.divider()
    st.markdown("#### Evaluation & Accuracy")
    if not evals:
        st.caption("No evaluation metrics available in GridFS.")
        return
    for item in evals:
        data = load_csv_from_gridfs(item["file_id"])
        friendly = _friendly_result_title(Path(item["relative_path"]))
        st.markdown(f"##### {friendly}")
        with st.container(border=True):
            if data.empty:
                st.info("No evaluation records available.")
                continue
            render_results_chart(data, friendly)
            with st.expander("View evaluation details", expanded=False):
                st.dataframe(data, use_container_width=True, hide_index=True)
                st.download_button("Download evaluation CSV",
                    data.to_csv(index=False).encode("utf-8"),
                    file_name=Path(item["filename"]).name, mime="text/csv",
                    key=f"download_eval_{analytics_name}_{item['file_id']}")


def render_analytics_section(folder_name: str, title: str, description: str,
                             gridfs_analytics_name: str | None = None):
    st.markdown(f"### {title}")
    st.caption(description)
    if gridfs_analytics_name:
        display_gridfs_analytics(gridfs_analytics_name, title)
        return
    folder = ANALYTICS_DIR / folder_name
    if not folder.exists():
        st.warning(f"Results folder not found: {folder_name}")
        return
    display_results_folder(folder, title)
    st.divider()
    display_evaluation_metrics(folder)


def render_cms():
    reviews_tab, feedback_tab = st.tabs(["CMS Reviews", "CMS Feedback"])
    with reviews_tab:
        render_analytics_section(
            "cms_results",
            "Count-Min Sketch — Reviews",
            "Frequency estimation of feature mentions in the review stream.",
            gridfs_analytics_name="cms_results"
        )
    with feedback_tab:
        render_analytics_section("cms_feedback_results", "Count-Min Sketch — Feedback",
            "Frequency estimation based on customer feedback records.",
            gridfs_analytics_name="cms_feedback_results")


def render_sparksql():
    st.markdown("### Spark SQL — Exact Analytics")
    st.caption("Exact analytics results generated from customer feedback.")

    total_tab, sentiment_tab, feature_tab, general_tab, types_tab = st.tabs([
        "Total Feedback",
        "Overall Sentiment",
        "Feature Sentiment",
        "General Sentiment",
        "Feedback Types"
    ])

    with total_tab:
        display_gridfs_analytics(
            "sparksql_total_feedback",
            "Spark SQL — Total Feedback"
        )

    with sentiment_tab:
        display_gridfs_analytics(
            "sparksql_overall_sentiment",
            "Spark SQL — Overall Sentiment"
        )

    with feature_tab:
        display_gridfs_analytics(
            "sparksql_feature_sentiment_by_product",
            "Spark SQL — Feature Sentiment by Product"
        )

    with general_tab:
        display_gridfs_analytics(
            "sparksql_general_sentiment_by_product",
            "Spark SQL — General Sentiment by Product"
        )

    with types_tab:
        display_gridfs_analytics(
            "sparksql_feedback_type_counts",
            "Spark SQL — Feedback Type Counts"
        )


def render_hll():
    reviews_tab, feedback_tab = st.tabs(["HLL Reviews", "HLL Feedback"])
    with reviews_tab:
        render_analytics_section(
            "hll_results",
            "HyperLogLog — Reviews",
            "Distinct-count estimation of entities in the review stream.",
            gridfs_analytics_name="hll_results"
        )
    with feedback_tab:
        st.markdown("### HyperLogLog — Feedback")
        st.caption("Distinct-count estimation for customer feedback.")
        feature_tab, general_tab = st.tabs(["Feature Feedback", "General Feedback"])
        with feature_tab:
            render_analytics_section("hll_feedback_results/feature_feedback",
                "HLL — Feature Feedback",
                "Distinct-count estimation for feature-related feedback.",
                gridfs_analytics_name="hll_feature_feedback")
        with general_tab:
            render_analytics_section("hll_feedback_results/general_feedback",
                "HLL — General Feedback",
                "Distinct-count estimation for general feedback.",
                gridfs_analytics_name="hll_general_feedback")


def render_analytics():
    """Render CMS/HLL analytics with consistent dashboard styling."""
    st.html("""
    <style>
    [data-testid="stMetric"] { background:#FFFFFF; border:1px solid #DCE8F7;
      border-radius:14px; padding:14px 16px; box-shadow:0 2px 8px rgba(37,99,235,.05); }
    [data-testid="stMetricLabel"] { color:#475569; font-weight:600; }
    [data-testid="stMetricValue"] { color:#1D4ED8; }
    [data-testid="stTabs"] button[role="tab"] { color:#1E40AF; font-weight:600; }
    [data-testid="stTabs"] button[aria-selected="true"] { background:#EFF6FF; border-radius:9px; }
    [data-testid="stExpander"] { border:1px solid #DCE8F7; border-radius:12px; background:#FFFFFF; }
    [data-testid="stVerticalBlockBorderWrapper"] { border-color:#DCE8F7 !important;
      border-radius:16px !important; background:#FFFFFF; padding:12px; }
    .analytics-section-spacer { height:14px; }
    h3,h4,h5 { color:#17365D; }
    </style>
    """)
    cms_tab, hll_tab = st.tabs(["Count-Min Sketch (CMS)", "HyperLogLog (HLL)"])
    cms_tab, hll_tab, sparksql_tab = st.tabs([
        "Count-Min Sketch (CMS)",
        "HyperLogLog (HLL)",
        "Spark SQL"
    ])

    with cms_tab:
        render_cms()

    with hll_tab:
        render_hll()

    with sparksql_tab:
        render_sparksql()