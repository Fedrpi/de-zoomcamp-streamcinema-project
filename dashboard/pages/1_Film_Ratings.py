import streamlit as st
import plotly.express as px
from utils.db import get_connection
from utils.queries import get_film_metrics, get_rating_distribution, get_genre_list

st.set_page_config(page_title="Film Ratings", layout="wide")
st.title("Film Ratings Analytics")

conn = get_connection()

# --- Sidebar filters ---
with st.sidebar:
    top_n = st.slider("Top N Films", min_value=5, max_value=25, value=10)
    genres = st.multiselect("Genre", options=get_genre_list(conn))
    dates = st.date_input("Date Range", value=[])

# Resolve date range (not used for mart_film_metrics snapshot queries, but passed for API consistency)
start_date = dates[0] if len(dates) > 0 else None
end_date = dates[1] if len(dates) > 1 else None

# --- Fetch data ---
try:
    df = get_film_metrics(conn, top_n=top_n, genres=genres, start_date=start_date, end_date=end_date)
    dist_df = get_rating_distribution(conn, genres=genres)
except Exception as e:
    st.error(
        "Could not load data. The data warehouse may be unavailable or still initialising. "
        "Check that all services are running with `make status`, then reload this page."
    )
    st.exception(e)
    st.stop()

# --- Layout: bar chart (left) + summary metrics (right) ---
col1, col2 = st.columns([2, 1])

with col1:
    if df.empty:
        st.info(
            "No data available for the selected filters. "
            "Try expanding the date range or clearing genre filters."
        )
    else:
        fig = px.bar(
            df,
            x="avg_rating",
            y="title",
            orientation="h",
            title=f"Top {top_n} Films by Average Rating",
            labels={"avg_rating": "Average Rating", "title": "Film"},
            color="avg_rating",
            color_continuous_scale="Blues",
        )
        fig.update_layout(
            yaxis={"categoryorder": "total ascending"},
            font=dict(family="Source Sans Pro, system-ui, sans-serif", size=14),
            title_font=dict(size=20),
        )
        st.plotly_chart(fig, use_container_width=True)

with col2:
    if not df.empty:
        st.metric("Films Rated", len(df))
        avg_across = df["avg_rating"].mean()
        st.metric("Average Rating", f"{avg_across:.2f}" if avg_across is not None else "—")

# --- Ratings distribution histogram ---
if not dist_df.empty:
    fig2 = px.histogram(
        dist_df,
        x="avg_rating",
        nbins=10,
        title="Ratings Distribution",
        labels={"avg_rating": "Average Rating"},
        range_x=[1, 5],
    )
    fig2.update_layout(
        font=dict(family="Source Sans Pro, system-ui, sans-serif", size=14),
        title_font=dict(size=20),
    )
    st.plotly_chart(fig2, use_container_width=True)
elif df.empty:
    pass  # already showed info message above
else:
    st.info(
        "No data available for the selected filters. "
        "Try expanding the date range or clearing genre filters."
    )
