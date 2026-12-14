
from pathlib import Path

import streamlit as st


DASHBOARD_ROOT = Path(__file__).resolve().parents[1]
CSS_FILE = DASHBOARD_ROOT / "assets" / "styles.css"


def load_theme():
    """Load the shared ReviewLens V2 stylesheet."""

    css = CSS_FILE.read_text(encoding="utf-8")

    st.markdown(
        f"<style>{css}</style>",
        unsafe_allow_html=True,
    )

import base64


def get_brand_logo_css(brand):
    filename = brand.lower().strip().replace(" ", "-")
    logo_path = DASHBOARD_ROOT / "assets" / "logos" / f"{filename}.png"

    if not logo_path.exists():
        return ""

    encoded = base64.b64encode(
        logo_path.read_bytes()
    ).decode("utf-8")

    return f"url('data:image/png;base64,{encoded}')"