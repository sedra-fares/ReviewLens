import json
import html
import textwrap
from pathlib import Path

import streamlit as st

from db import get_feedback_collection, get_reviews_collection
from product_intelligence import render_product_intelligence


def render_html(content: str):
    """Render HTML while removing leading indentation from every line."""
    cleaned_html = "\n".join(line.lstrip() for line in content.splitlines()).strip()
    st.markdown(cleaned_html, unsafe_allow_html=True)



# ============================================================
# PAGE CONFIGURATION
# ============================================================

st.set_page_config(
    page_title="ReviewLens",
    page_icon="🔎",
    layout="wide",
    initial_sidebar_state="collapsed",
)


# ============================================================
# CUSTOM STYLING
# ============================================================

render_html(
        """
    <style>
    :root {
        --primary-blue: #2563EB;
        --dark-blue: #163B70;
        --light-blue: #EFF6FF;
        --border-blue: #DBEAFE;
        --text-dark: #172B4D;
        --text-muted: #64748B;
    }

    .stApp {
        background-color: #FFFFFF;
    }

    .main-title {
        font-size: 2.6rem;
        font-weight: 800;
        color: #163B70;
        margin-bottom: 0;
        letter-spacing: -1px;
    }

    .subtitle {
        font-size: 1rem;
        color: #64748B;
        margin-top: 5px;
        margin-bottom: 30px;
    }

    .section-title {
        font-size: 1.6rem;
        font-weight: 750;
        color: #163B70;
        margin-bottom: 15px;
    }

    .section-subtitle {
        font-size: 0.95rem;
        color: #64748B;
        margin-top: -8px;
        margin-bottom: 24px;
    }

    /* ---------------- BRAND CARDS ---------------- */

    .brand-card {
        background: #FFFFFF;
        border: 1px solid #DBEAFE;
        border-radius: 20px;
        padding: 24px 18px;
        height: 235px;
        display: flex;
        flex-direction: column;
        align-items: center;
        justify-content: center;
        text-align: center;
        box-shadow: 0 4px 14px rgba(37, 99, 235, 0.06);
        transition: all 0.25s ease;
    }

    .brand-card:hover {
        border-color: #93C5FD;
        box-shadow: 0 10px 25px rgba(37, 99, 235, 0.12);
        transform: translateY(-3px);
    }

    .brand-logo {
        width: 76px;
        height: 76px;
        min-width: 76px;
        border-radius: 50%;
        background: linear-gradient(135deg, #2563EB, #1D4ED8);
        color: #FFFFFF;
        font-size: 2rem;
        font-weight: 800;
        display: flex;
        align-items: center;
        justify-content: center;
        margin: 0 auto 18px auto;
        box-shadow: 0 5px 15px rgba(37, 99, 235, 0.2);
    }

    .brand-name {
        font-size: 1.15rem;
        font-weight: 750;
        color: #163B70;
        overflow-wrap: anywhere;
        max-height: 52px;
        overflow: hidden;
    }

    .brand-meta {
        font-size: 0.9rem;
        color: #64748B;
        margin-top: 10px;
    }

    .brand-arrow {
        color: #2563EB;
        font-size: 1.3rem;
        font-weight: 700;
        margin-top: 10px;
    }

    /* ---------------- BRAND OVERVIEW ---------------- */

    .brand-header-card {
        background: linear-gradient(135deg, #1D4ED8 0%, #2563EB 60%, #60A5FA 100%);
        border-radius: 20px;
        padding: 28px;
        color: white;
        margin-bottom: 24px;
        box-shadow: 0 8px 24px rgba(37, 99, 235, 0.14);
    }

    .brand-header-name {
        font-size: 2rem;
        font-weight: 800;
        color: white;
        margin-bottom: 5px;
        overflow-wrap: anywhere;
    }

    .brand-header-caption {
        color: #DBEAFE;
        font-size: 0.95rem;
    }

    .overview-card {
        background-color: white;
        border: 1px solid #DBEAFE;
        border-radius: 16px;
        padding: 20px;
        min-height: 115px;
        box-shadow: 0 3px 10px rgba(37, 99, 235, 0.04);
    }

    .overview-label {
        font-size: 0.9rem;
        font-weight: 600;
        color: #64748B;
        margin-bottom: 8px;
    }

    .overview-value {
        font-size: 1.8rem;
        font-weight: 800;
        color: #1D4ED8;
    }

    /* ---------------- PRODUCT CARDS ---------------- */

    .product-card {
        background-color: #FFFFFF;
        border: 1px solid #DBEAFE;
        border-radius: 16px;
        padding: 15px;
        min-height: 205px;
        height: 205px;
        overflow: hidden;
        box-shadow: 0 3px 10px rgba(37, 99, 235, 0.05);
        text-align: center;
    }

    .product-symbol {
        width: 48px;
        height: 48px;
        margin: 0 auto 12px auto;
        border-radius: 14px;
        background: #EFF6FF;
        border: 1px solid #DBEAFE;
        color: #2563EB;
        display: flex;
        align-items: center;
        justify-content: center;
        font-size: 1.65rem;
        font-weight: 800;
        line-height: 1;
    }

    .product-title {
        color: #163B70;
        font-size: 0.95rem;
        font-weight: 700;
        line-height: 1.4;
        height: 52px;
        overflow: hidden;
        display: -webkit-box;
        -webkit-line-clamp: 3;
        -webkit-box-orient: vertical;
        overflow-wrap: anywhere;
    }

    .product-meta {
        color: #64748B;
        font-size: 0.82rem;
        margin-top: 9px;
        overflow-wrap: anywhere;
    }

    /* ---------------- BUTTONS ---------------- */

    div.stButton > button {
        border-radius: 10px;
        border: 1px solid #BFDBFE;
        color: #1D4ED8;
        background-color: #FFFFFF;
        font-weight: 650;
        transition: all 0.2s ease;
    }

    div.stButton > button:hover {
        border-color: #2563EB;
        color: #FFFFFF;
        background-color: #2563EB;
    }

    div.stButton > button[kind="primary"] {
        background-color: #2563EB;
        color: white;
        border-color: #2563EB;
    }

    div.stButton > button[kind="primary"]:hover {
        background-color: #1D4ED8;
        border-color: #1D4ED8;
    }

    /* Search input */
    div[data-baseweb="input"] {
        border-radius: 10px;
    }

    /* Tabs */
    .stTabs [data-baseweb="tab-list"] {
        gap: 12px;
    }

    .stTabs [data-baseweb="tab"] {
        color: #64748B;
        font-weight: 600;
    }

    .stTabs [aria-selected="true"] {
        color: #2563EB !important;
    }

    </style>
    """
    )





# ============================================================
# DATA LOADING
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent

PRODUCTS_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "products.jsonl"
)


@st.cache_data
def load_products():
    """Load the product catalog from the local processed JSONL file."""

    products = []

    if not PRODUCTS_FILE.exists():
        return products

    with open(PRODUCTS_FILE, "r", encoding="utf-8") as file:
        for line in file:
            line = line.strip()

            if not line:
                continue

            try:
                product = json.loads(line)

                if isinstance(product, dict):
                    products.append(product)

            except json.JSONDecodeError:
                continue

    return products


def get_product_asin(product):
    """Retrieve the product identifier."""

    return (
        product.get("parent_asin")
        or product.get("asin")
        or product.get("product_id")
    )


def get_product_title(product):
    """Retrieve the product title."""

    return (
        product.get("title")
        or product.get("product_title")
        or product.get("name")
        or "Untitled Product"
    )


def get_product_brand(product):
    """Retrieve the brand name."""

    brand = product.get("brand")

    if isinstance(brand, dict):
        brand = brand.get("name")

    if not brand:
        brand = product.get("brand_name")

    return str(brand).strip() if brand else "Unknown Brand"


def get_product_description(product):
    """Retrieve the product description."""

    description = (
        product.get("description")
        or product.get("product_description")
        or ""
    )

    if isinstance(description, list):
        description = " ".join(str(item) for item in description)

    return str(description)


def get_product_type(product):
    """Retrieve the product type/category."""

    return (
        product.get("product_type")
        or product.get("category")
        or product.get("main_category")
        or "Not specified"
    )


def get_product_image(product):
    """
    Retrieve a product image from the available product fields.
    Supports URLs, local paths, and common image field formats.
    """

    image_candidates = [
        product.get("image"),
        product.get("image_url"),
        product.get("thumbnail"),
        product.get("thumbnail_url"),
        product.get("images"),
        product.get("image_urls"),
    ]

    for candidate in image_candidates:

        if not candidate:
            continue

        if isinstance(candidate, str):
            return candidate

        if isinstance(candidate, list):

            for item in candidate:

                if isinstance(item, str):
                    return item

                if isinstance(item, dict):
                    image_url = (
                        item.get("url")
                        or item.get("hi_res")
                        or item.get("large")
                        or item.get("thumb")
                    )

                    if image_url:
                        return image_url

        if isinstance(candidate, dict):
            image_url = (
                candidate.get("url")
                or candidate.get("hi_res")
                or candidate.get("large")
                or candidate.get("thumb")
            )

            if image_url:
                return image_url

    return None


# ============================================================
# SESSION STATE
# ============================================================

if "current_page" not in st.session_state:
    st.session_state.current_page = "Brands"

if "selected_brand" not in st.session_state:
    st.session_state.selected_brand = None

if "selected_product" not in st.session_state:
    st.session_state.selected_product = None


def navigate_to(page):
    st.session_state.current_page = page


def select_brand(brand):
    st.session_state.selected_brand = brand
    st.session_state.selected_product = None
    navigate_to("Brand Overview")


def select_product(product):
    st.session_state.selected_product = product
    navigate_to("Product Intelligence")


# ============================================================
# DATABASE HELPERS
# ============================================================

@st.cache_resource
def get_reviews_collection_cached():
    """Cache the MongoDB reviews collection handle."""

    return get_reviews_collection()


def get_product_review_count(parent_asin):
    """Count reviews for one product in MongoDB."""

    if not parent_asin:
        return 0

    reviews_collection = get_reviews_collection_cached()

    return reviews_collection.count_documents(
        {"parent_asin": parent_asin}
    )


def get_brand_review_count(parent_asins):
    """Count review documents for the selected brand's catalog products."""
    return get_reviews_collection_cached().count_documents(
        {"parent_asin": {"$in": parent_asins}}
    )


def get_brand_feedback_count(parent_asins):
    """Count feedback documents for the selected brand's catalog products."""
    return get_feedback_collection().count_documents(
        {"parent_asin": {"$in": parent_asins}}
    )


def get_brand_average_rating(parent_asins):
    """Average valid review ratings for the selected brand's catalog products."""
    result = list(
        get_reviews_collection_cached().aggregate(
            [
                {
                    "$match": {
                        "parent_asin": {"$in": parent_asins},
                        "rating": {"$gte": 1, "$lte": 5},
                        "$expr": {
                            "$in": [{"$type": "$rating"}, ["int", "long"]]
                        },
                    }
                },
                {
                    "$group": {
                        "_id": None,
                        "average_rating": {"$avg": "$rating"},
                    }
                },
            ]
        )
    )

    if not result:
        return None

    average_rating = result[0].get("average_rating")

    if average_rating is None:
        return None

    return round(float(average_rating), 2)


# ============================================================
# LOAD DATA
# ============================================================

products = load_products()

if not products:
    st.error(
        "Products catalog was not found or contains no data."
    )

    st.caption(f"Expected file: {PRODUCTS_FILE}")

    st.stop()


# Build the brand catalog from the local product catalog.
brands_dict = {}

for product in products:
    brand = get_product_brand(product)

    if brand == "Unknown Brand":
        continue

    brands_dict.setdefault(brand, []).append(product)


brands = sorted(
    brands_dict.keys(),
    key=lambda brand: brand.lower(),
)


# ============================================================
# HEADER
# ============================================================

st.markdown(
    '<div class="main-title">ReviewLens</div>',
    unsafe_allow_html=True,
)

render_html(
        """
    <div class="subtitle">
        Product Review Intelligence Platform
    </div>
    """
    )


# ============================================================
# PAGE 1: BRANDS
# ============================================================

if st.session_state.current_page == "Brands":

    st.markdown(
        '<div class="section-title">Explore Brands</div>',
        unsafe_allow_html=True,
    )

    st.markdown(
        '<div class="section-subtitle">'
        'Discover brands and explore their products and customer feedback.'
        '</div>',
        unsafe_allow_html=True,
    )

    search_query = st.text_input(
        "Search brands",
        placeholder="Enter a brand name...",
    ).strip().lower()

    filtered_brands = [
        brand
        for brand in brands
        if search_query in brand.lower()
    ]

    if not filtered_brands:
        st.info("No brands found.")

    else:
        columns_per_row = 3

        for start in range(
            0,
            len(filtered_brands),
            columns_per_row,
        ):

            row_brands = filtered_brands[
                start:start + columns_per_row
            ]

            columns = st.columns(columns_per_row)

            for column, brand in zip(columns, row_brands):

                brand_products = brands_dict[brand]

                brand_initial = html.escape(
                    brand.strip()[0].upper()
                    if brand.strip()
                    else "?"
                )

                safe_brand = html.escape(brand)

                with column:

                    render_html(
        f"""
                        <div class="brand-card">
                            <div class="brand-logo">
                                {brand_initial}
                            </div>

                            <div class="brand-name">
                                {safe_brand}
                            </div>

                            <div class="brand-meta">
                                {len(brand_products)} products
                            </div>

                            <div class="brand-arrow">
                                ↓
                            </div>
                        </div>
                        """
    )

                    st.write("")

                    if st.button(
                        "Explore Brand",
                        key=f"brand_{brand}",
                        use_container_width=True,
                        type="primary",
                    ):
                        select_brand(brand)
                        st.rerun()


# ============================================================
# PAGE 2: BRAND OVERVIEW
# ============================================================

elif st.session_state.current_page == "Brand Overview":

    selected_brand = st.session_state.selected_brand

    if not selected_brand:
        st.warning("Please select a brand first.")

        if st.button("Back to Brands"):
            navigate_to("Brands")
            st.rerun()

        st.stop()

    if st.button("← Back to Brands"):
        navigate_to("Brands")
        st.rerun()

    safe_selected_brand = html.escape(selected_brand)

    render_html(
        f"""
        <div class="brand-header-card">
            <div class="brand-header-name">
                {safe_selected_brand}
            </div>

            <div class="brand-header-caption">
                Brand overview and customer feedback summary
            </div>
        </div>
        """
    )

    brand_products = brands_dict.get(
        selected_brand,
        [],
    )

    brand_parent_asins = sorted(
        {asin for product in brand_products if (asin := get_product_asin(product))}
    )
    brand_review_count = get_brand_review_count(brand_parent_asins)
    brand_feedback_count = get_brand_feedback_count(brand_parent_asins)
    brand_average_rating = get_brand_average_rating(brand_parent_asins)

    average_rating_display = (
        f"⭐ {brand_average_rating:.2f} / 5"
        if brand_average_rating is not None
        else "N/A"
    )

    # Brand overview metrics
    metric_col1, metric_col2, metric_col3, metric_col4 = st.columns(4)

    with metric_col1:
        render_html(
        f"""
            <div class="overview-card">
                <div class="overview-label">
                    Total Products
                </div>

                <div class="overview-value">
                    {len(brand_products)}
                </div>
            </div>
            """
    )

    with metric_col2:
        render_html(
        f"""
            <div class="overview-card">
                <div class="overview-label">
                    Total Reviews
                </div>

                <div class="overview-value">
                    {brand_review_count:,}
                </div>
            </div>
            """
    )

    with metric_col3:
        render_html(
            f"""
            <div class="overview-card">
                <div class="overview-label">
                    Total Feedback
                </div>

                <div class="overview-value">
                    {brand_feedback_count:,}
                </div>
            </div>
            """
        )

    with metric_col4:
        render_html(
        f"""
            <div class="overview-card">
                <div class="overview-label">
                    Average Brand Rating
                </div>

                <div class="overview-value">
                    {average_rating_display}
                </div>
            </div>
            """
    )

    st.write("")
    st.divider()

    st.markdown(
        '<div class="section-title">Products</div>',
        unsafe_allow_html=True,
    )

    st.markdown(
        '<div class="section-subtitle">'
        'Explore individual products and their review intelligence.'
        '</div>',
        unsafe_allow_html=True,
    )

    # Display all products in consistent rows of four cards.
    displayed_products = brand_products
    columns_per_row = 4

    for row_start in range(0, len(displayed_products), columns_per_row):
        row_products = displayed_products[row_start:row_start + columns_per_row]
        product_columns = st.columns(columns_per_row)

        for index, (column, product) in enumerate(
            zip(product_columns, row_products), start=row_start
        ):
            product_title = get_product_title(product)
            parent_asin = get_product_asin(product)
            product_review_count = get_product_review_count(parent_asin)

            safe_product_title = html.escape(product_title)
            safe_parent_asin = html.escape(str(parent_asin or "N/A"))

            with column:
                render_html(
                    f"""
                    <div class="product-card">
                        <div class="product-symbol" aria-label="Product symbol">▣</div>
                        <div class="product-title">{safe_product_title}</div>
                        <div class="product-meta">Product ID: {safe_parent_asin}</div>
                        <div class="product-meta">Reviews: {product_review_count:,}</div>
                    </div>
                    """
                )
                st.write("")

                if st.button(
                    "View Intelligence",
                    key=f"product_{selected_brand}_{index}",
                    use_container_width=True,
                    type="primary",
                ):
                    select_product(product)
                    st.rerun()

    if not displayed_products:
        st.info("No products are available for this brand.")


# ============================================================
# PAGE 3: PRODUCT INTELLIGENCE
# ============================================================

elif st.session_state.current_page == "Product Intelligence":

    selected_product = st.session_state.selected_product

    if not selected_product:
        st.warning("Please select a product first.")

        if st.button("Back to Brands"):
            navigate_to("Brands")
            st.rerun()

        st.stop()

    if st.button("← Back to Brand Overview"):
        navigate_to("Brand Overview")
        st.rerun()

    render_product_intelligence(selected_product)

