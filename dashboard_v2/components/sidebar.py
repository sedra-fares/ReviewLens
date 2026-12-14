
import streamlit as st


def render_sidebar(brand_count=0, product_count=0):

    current_page = st.session_state.current_page

    with st.sidebar:

        # ============================
        # BRANDING
        # ============================

        st.html("""
            <div class="sidebar-brand">
                <div class="sidebar-logo">◈</div>
                <div>
                    <div class="sidebar-brand-title">
                        ReviewLens
                    </div>
                    <div class="sidebar-brand-subtitle">
                        Customer Intelligence
                    </div>
                </div>
            </div>
            <div class="sidebar-divider"></div>
            <div class="sidebar-section-label">
                WORKSPACE
            </div>
        """)

        # ============================
        # NAVIGATION
        # ============================

        pages = [
            (
                "Brands",
                "Brands Explorer",
                ":material/grid_view:",
                False,
            ),
            (
                "Brand Overview",
                "Brand Overview",
                ":material/layers:",
                not st.session_state.selected_brand,
            ),
            (
                "Product Intelligence",
                "Product Intelligence",
                ":material/monitoring:",
                not st.session_state.selected_product,
            ),
        ]

        for page, label, icon, disabled in pages:

            active = current_page == page

            if st.button(
                    label,
                    icon=icon,
                    key=f"sidebar_nav_{page.replace(' ', '_')}",
                    type="primary" if active else "secondary",
                    use_container_width=True,
                    disabled=disabled,
            ):
                st.session_state.current_page = page
                st.rerun()

        # ============================
        # DATA SOURCE
        # ============================

        st.html(f"""
            <div class="sidebar-data-card">
                <div class="sidebar-data-label">
                    DATA SOURCE
                </div>
                <div class="sidebar-data-title">
                    Amazon Reviews 2023
                </div>
                <div class="sidebar-data-subtitle">
                    Electronics Dataset
                </div>
                <div class="sidebar-divider"></div>
                <div class="sidebar-stats">
                    <div>
                        <div class="sidebar-stat-value">
                            {brand_count}
                        </div>
                        <div class="sidebar-stat-label">
                            Brands
                        </div>
                    </div>
                    <div>
                        <div class="sidebar-stat-value">
                            {product_count}
                        </div>
                        <div class="sidebar-stat-label">
                            Products
                        </div>
                    </div>
                </div>
            </div>
            <div class="sidebar-footer">
                ReviewLens · Big Data Analytics
            </div>
        """)
