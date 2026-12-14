import json
import html
import textwrap
from pathlib import Path
from components.theme import load_theme
import streamlit as st
from components.sidebar import render_sidebar
from db import get_feedback_collection, get_reviews_collection
from product_intelligence import render_product_intelligence
from components.theme import load_theme, get_brand_logo_css
from components.kpi_card import render_kpi_card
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
    initial_sidebar_state="expanded",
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
load_theme()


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
# SIDEBAR
# ============================================================
render_sidebar(
    brand_count=len(brands),
    product_count=len(products),
)

# ============================================================
# PAGE 1: BRANDS
# ============================================================

if st.session_state.current_page == "Brands":

    st.markdown(
        '<div class="main-title">Brands Explorer</div>',
        unsafe_allow_html=True,
    )

    st.markdown(
        '<div class="section-subtitle">'
        'Discover brands and explore their products and customer feedback.'
        '</div>',
        unsafe_allow_html=True,
    )

    brand_display_names = {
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

    filtered_brands = brands

    if not filtered_brands:
        st.info("No brands found.")

    else:
        columns_per_row = 5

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

                display_name = brand_display_names.get(
                    brand.lower(),
                    brand.title(),
                )

                brand_key = (
                    brand.lower().strip().replace(" ", "-")
                )

                logo_css = get_brand_logo_css(brand)

                with column:

                    if logo_css:
                        st.markdown(
                            f"""
                            <style>
                            .st-key-brand_{brand_key} button::before {{
                                content: "";
                                display: block;
                                width: 120px;
                                max-width: 100%;
                                height: 65px;
                                background-image: {logo_css};
                                background-size: contain;
                                background-repeat: no-repeat;
                                background-position: center;
                                margin: 0 auto 16px;
                            }}
                            </style>
                            """,
                            unsafe_allow_html=True,
                        )

                    st.button(
                        f"**{display_name}**\n\n"
                        f"{len(brand_products)} products",
                        key=f"brand_{brand_key}",
                        use_container_width=True,
                        on_click=select_brand,
                        args=(brand,),
                    )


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

    # Back navigation
    if st.button(
            "Back to Brands",
            icon=":material/arrow_back:",
            key="back_to_brands",
    ):
        navigate_to("Brands")
        st.rerun()

    # Brand header
    brand_display_names = {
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

    display_name = brand_display_names.get(
        selected_brand.lower(),
        selected_brand.title(),
    )

    safe_brand = html.escape(display_name)
    logo_css = get_brand_logo_css(selected_brand)

    st.html(f"""
        <div class="brand-page-header">
            <div class="brand-page-logo"
                 style="background-image: {logo_css};">
            </div>
            <div>
                <div class="brand-page-title">
                    {safe_brand}
                </div>
                <div class="brand-page-subtitle">
                    Brand overview and customer feedback intelligence
                </div>
            </div>
        </div>
    """)

    # ========================================================
    # BRAND ANALYTICS
    # ========================================================

    brand_products = brands_dict.get(
        selected_brand,
        [],
    )

    brand_parent_asins = sorted({
        asin
        for product in brand_products
        if (asin := get_product_asin(product))
    })

    brand_review_count = get_brand_review_count(
        brand_parent_asins
    )

    brand_feedback_count = get_brand_feedback_count(
        brand_parent_asins
    )

    brand_average_rating = get_brand_average_rating(
        brand_parent_asins
    )

    average_rating_display = (
        f"{brand_average_rating:.2f} / 5"
        if brand_average_rating is not None
        else "N/A"
    )


    # ========================================================
    # BRAND KPI CARDS
    # ========================================================

    metrics = [
        {
            "label": "Total Products",
            "value": f"{len(brand_products):,}",
            "description": "Products in catalog",
            "icon": "products",
            "color": "blue",
        },
        {
            "label": "Total Reviews",
            "value": f"{brand_review_count:,}",
            "description": "Processed reviews",
            "icon": "reviews",
            "color": "purple",
        },
        {
            "label": "Total Feedback",
            "value": f"{brand_feedback_count:,}",
            "description": "Extracted feature opinions",
            "icon": "feedback",
            "color": "green",
        },
        {
            "label": "Average Rating",
            "value": average_rating_display,
            "description": "Across processed reviews",
            "icon": "rating",
            "color": "amber",
            "rating": brand_average_rating,
        },
    ]

    metric_columns = st.columns(4)

    for column, metric in zip(metric_columns, metrics):

        with column:
            render_kpi_card(**metric)

    # ========================================================
    # PRODUCTS SECTION
    # ========================================================

    st.divider()

    st.markdown(
        '<div class="section-title">Products</div>',
        unsafe_allow_html=True,
    )

    st.markdown(
        '<div class="section-subtitle">'
        'Select a product to explore its customer feedback.'
        '</div>',
        unsafe_allow_html=True,
    )

    if not brand_products:
        st.info("No products are available for this brand.")

    else:

        columns_per_row = 5

        for start in range(
                0, len(brand_products), columns_per_row
        ):

            row_products = brand_products[
                start:start + columns_per_row
            ]

            product_columns = st.columns(columns_per_row)

            for index, (column, product) in enumerate(
                    zip(product_columns, row_products),
                    start=start,
            ):

                product_title = get_product_title(product)
                parent_asin = get_product_asin(product)
                product_category = get_product_type(product)
                product_review_count = (
                    get_product_review_count(parent_asin)
                )

                product_image = get_product_image(product)

                product_key = f"product_card_{index}"

                with column:

                    if product_image:
                        safe_image = html.escape(
                            product_image,
                            quote=True,
                        )

                        st.html(f"""
                            <style>
                            .st-key-{product_key} button::before {{
                                content: "";
                                display: block;
                                width: 100%;
                                height: 130px;
                                background-image: url("{safe_image}");
                                background-size: contain;
                                background-repeat: no-repeat;
                                background-position: center;
                                margin-bottom: 12px;
                                flex-shrink: 0;
                            }}
                            </style>
                        """)



                    st.button(
                        f"*{product_category}*\n\n"
                        f"**{product_title}**\n\n"
                        f"{product_review_count:,} reviews\n\n"
                        f"`View Intelligence →`",
                        key=product_key,
                        use_container_width=True,
                        on_click=select_product,
                        args=(product,),
                        help=product_title,
                    )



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

    if st.button("← Back to Brand Overview", key="back_to_brands"):
        navigate_to("Brand Overview")
        st.rerun()

    render_product_intelligence(selected_product)