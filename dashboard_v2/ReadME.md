# ReviewLens dashboard

The Streamlit dashboard presents product metadata, review and feedback counts, sentiment trends, 90-day rating windows, approximate analytics, and the latest stored product reports and linked issues.

## Run locally

1. From the repository root, activate a Python 3.11 environment and run `python -m pip install -r requirements.txt`.
2. Restore the local product catalog at `data/processed/products.jsonl`. See [dataset preparation](../tasks/data_preparation.md).
3. Set `MONGODB_URI` in the root `.env` or process environment. The root dotenv file overrides matching process variables. Alternatively, use `MONGO_URI` and optionally `MONGO_DATABASE` in an ignored `.streamlit/secrets.toml`. Use the shared `reviewlens` database for the integrated deployment, including its event-time and GridFS data. Use your own authorized read account.
4. Run:

   ```sh
   python -m streamlit run dashboard_v2/app.py
   ```

Open `http://localhost:8501`. Keep credentials in local configuration.

## Data sources

| Source | Dashboard use |
|---|---|
| Local `products.jsonl` | Brand and product navigation, metadata, original Amazon ratings, and images |
| Atlas `reviews`, `feedback`, and `review_windows` | Product counts, extracted opinions, sentiment, and historical rating distributions |
| Atlas default GridFS bucket | Product CMS counts and feature HLL estimates. The dashboard calculates accuracy summaries from the plotted result rows. |
| Atlas `feature_reports` and `issues` | Latest versioned product report and linked issues |

Dashboard-only use requires the local catalog and read access to existing Atlas data. See the [project setup](../README.md#full-pipeline) for generating analytics and reports.
