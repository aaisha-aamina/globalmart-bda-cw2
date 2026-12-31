"""Task 3.3: Streamlit dashboard for product satisfaction.

Start it from the project folder:
    streamlit run phase3_serving/app.py
"""
from datetime import datetime

import altair as alt
import streamlit as st
from azure.core.exceptions import AzureError

import dashboard_data as data

COSMOS = "Cosmos DB (live)"
SAVED = "Saved copy (Parquet)"
CACHE_SECONDS = 600

st.set_page_config(page_title="GlobalMart product satisfaction",
                   layout="wide")


@st.cache_data(ttl=CACHE_SECONDS, show_spinner="Loading products...")
def load_products(source):
    """Load once, then reuse the result for 10 minutes.

    Streamlit runs this whole file again after every click. The cache
    stops each click from sending a new, charged request to Cosmos DB.
    """
    loaded_at = datetime.now().strftime("%H:%M:%S")
    if source == COSMOS:
        products, charge = data.load_from_cosmos()
        return products, f"Read from Cosmos DB at {loaded_at}," \
                         f" using {charge:.2f} RU"
    return data.load_saved_copy(), f"Read from the saved copy at {loaded_at}"


def show_numbers(products):
    """Show four headline numbers."""
    columns = st.columns(4)
    columns[0].metric("Products", f"{len(products):,}")
    columns[1].metric("Average satisfaction (1 to 5)",
                      f"{products['secondary_metric'].mean():.2f}")
    columns[2].metric("Average price (published units)",
                      f"{products['primary_metric'].mean():,.2f}")
    columns[3].metric("Purchase intent: yes",
                      f"{products['target_label'].mean():.1%}")


def show_scores(products):
    """Chart how many products have each satisfaction score."""
    counts = data.count_scores(products)
    base = alt.Chart(counts).encode(
        y=alt.Y("score:O", title="Satisfaction score (1 = lowest)"),
        x=alt.X("products:Q", title="Number of products",
                axis=alt.Axis(tickCount=5, tickMinStep=1,
                              gridColor="#e7e7e7")),
        tooltip=[alt.Tooltip("score:O", title="Satisfaction score"),
                 alt.Tooltip("products:Q", title="Products", format=","),
                 alt.Tooltip("share:Q", title="Share", format=".1%")],
    )
    bars = base.mark_bar(size=24, color="#257de0", cornerRadiusEnd=4)
    labels = base.mark_text(align="left", dx=6, color="#191919",
                            fontSize=13).encode(
        text=alt.Text("products:Q", format=","))
    st.altair_chart((bars + labels).properties(height=280), width="stretch")


def main():
    st.title("GlobalMart product satisfaction")
    st.caption("Consumer electronics: 1,000 products chosen from the 9,000 "
               "in the Kaggle dataset with a fixed seed (20521439)")

    with st.sidebar:
        st.header("Data")
        source = st.radio("Data source", [COSMOS, SAVED])
        if st.button("Reload data"):
            load_products.clear()

    try:
        products, message = load_products(source)
    except (AzureError, SystemExit, OSError):
        # Show a safe message only. Details could reveal account settings.
        st.error(f"Could not read from: {source}. Choose the other data "
                 "source in the sidebar, or check the .env file.")
        st.stop()
    if products.empty:
        st.warning("There are no products to show.")
        st.stop()
    st.sidebar.caption(f"{message}. Kept in the cache for "
                       f"{CACHE_SECONDS // 60} minutes.")

    category = st.selectbox(
        "Product category",
        [data.ALL_CATEGORIES, *sorted(products["category"].unique())])
    chosen = data.filter_category(products, category)

    show_numbers(chosen)

    st.subheader(f"Customer satisfaction: {category}")
    show_scores(chosen)

    st.subheader(f"10 lowest-rated products: {category}")
    lowest = chosen["secondary_metric"].min()
    tied = int((chosen["secondary_metric"] == lowest).sum())
    st.caption(f"{tied:,} products share the lowest score, {lowest:.0f} out "
               "of 5. Among equal scores, higher prices are listed first.")
    st.dataframe(
        data.lowest_rated(chosen), hide_index=True, width="stretch",
        column_config={"Price (published units)":
                       st.column_config.NumberColumn(format="%.2f")})
    st.caption("Prices use the currency units published by Kaggle, which "
               "does not name the currency.")


main()
