## Streamlit Dashboard

ReviewLens includes an interactive Streamlit dashboard for exploring customer reviews, product feedback, and stored analytics results by brand and product.

### Dashboard Features

- **Brand and Product Overview:** Compare review and feedback totals. The product overview also shows average rating, exact distinct customers, extracted feature opinions, and recurring features.
- **Product Sentiment:** View Overall, Feature, or General feedback sentiment. Extracted feature totals and aggregate sentiment include singletons. Individual feature charts and selectors require at least two mentions.
- **Sentiment Trends:** Group MongoDB feedback into weekly, monthly, or quarterly periods for a product or a recurring feature.
- **Spark Event-Time Analytics:** View review volume and rating distribution from stored 90-day windows in `reviewlens.review_windows`. The configured watermark is seven days.
- **AI Product Report:** Read the latest stored report, its snapshot and evidence counts, and its linked issues. The dashboard does not generate reports.
- **CMS and HLL:** View precomputed results and evaluation metrics when the corresponding CSV outputs are available.

### Running the Dashboard Locally

#### 1. Install Dependencies

Make sure Python is installed, then install the required dashboard dependencies:

```bash
pip install -r requirements.txt
```

#### 2. Configure MongoDB

The dashboard requires access to the ReviewLens MongoDB database.

Configure your MongoDB connection URI and database name using the environment variables expected by the dashboard.

Each team member should use their own authorized MongoDB connection configuration. Do not share or commit credentials.

#### 3. Run the Dashboard

From the repository root, run:

```bash
streamlit run dashboard/app.py
```

The dashboard will open in your browser at:

```text
http://localhost:8501
```

If the page does not open automatically, copy the URL printed in the terminal and open it in your browser.

### Notes

- Ensure MongoDB is accessible before running the dashboard.
- Make sure the required datasets and analytics outputs are available.
- Each team member must install the required dependencies and configure their local environment.
