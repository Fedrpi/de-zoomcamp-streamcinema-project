import streamlit as st
import plotly.express as px
import pandas as pd
from utils.db import get_connection
from utils.queries import get_viewing_trends, get_most_watched, get_device_breakdown, get_genre_list, get_date_range

st.set_page_config(page_title="Viewing Trends", layout="wide")
st.title("Viewing Trends")

conn = get_connection()

# --- Sidebar filters ---
with st.sidebar:
    granularity = st.radio("Granularity", ["Daily", "Weekly"], index=0)
    genres = st.multiselect("Genre", options=get_genre_list(conn))
    min_date, max_date = get_date_range(conn)
    if min_date is not None and max_date is not None:
        dates = st.date_input("Date Range", value=[min_date, max_date])
    else:
        dates = st.date_input("Date Range", value=[])

# Resolve date range — handle incomplete selection (single date)
if len(dates) == 2:
    start_date, end_date = dates[0], dates[1]
elif len(dates) == 1:
    start_date = end_date = dates[0]
else:
    start_date = min_date
    end_date = max_date

# --- Fetch data ---
try:
    df = get_viewing_trends(conn, genres=genres, start_date=start_date, end_date=end_date)
    watched_df = get_most_watched(conn, genres=genres, start_date=start_date, end_date=end_date)
    device_df = get_device_breakdown(conn, genres=genres, start_date=start_date, end_date=end_date)
except Exception as e:
    st.error(
        "Could not load data. The data warehouse may be unavailable or still initialising. "
        "Check that all services are running with `make status`, then reload this page."
    )
    st.exception(e)
    st.stop()

# --- Chart 1: Daily / Weekly view volume line ---
if df.empty:
    st.info(
        "No data available for the selected filters. "
        "Try expanding the date range or clearing genre filters."
    )
else:
    plot_df = df.copy()
    if granularity == "Weekly":
        plot_df["view_date"] = pd.to_datetime(plot_df["view_date"])
        plot_df = (
            plot_df.set_index("view_date")
            .groupby("genre")
            .resample("W")
            .agg({"view_count": "sum", "unique_viewers": "sum", "films_watched": "sum"})
            .reset_index()
        )

    fig = px.line(
        plot_df,
        x="view_date",
        y="view_count",
        color="genre",
        title=f"{granularity} View Volume by Genre",
        labels={"view_date": "Date", "view_count": "Views"},
    )
    fig.update_layout(
        font=dict(family="Source Sans Pro, system-ui, sans-serif", size=14),
        title_font=dict(size=20),
    )
    st.plotly_chart(fig, use_container_width=True)

# --- Charts 2 & 3: Most-watched films and device breakdown (side by side) ---
col1, col2 = st.columns([1, 1])

with col1:
    if not watched_df.empty:
        fig2 = px.bar(
            watched_df,
            x="view_count",
            y="title",
            orientation="h",
            title="Most-Watched Films",
            labels={"view_count": "View Count", "title": "Film"},
        )
        fig2.update_layout(
            yaxis={"categoryorder": "total ascending"},
            font=dict(family="Source Sans Pro, system-ui, sans-serif", size=14),
            title_font=dict(size=20),
        )
        st.plotly_chart(fig2, use_container_width=True)
    else:
        st.info(
            "No data available for the selected filters. "
            "Try expanding the date range or clearing genre filters."
        )

with col2:
    if not device_df.empty:
        fig3 = px.bar(
            device_df,
            x="device",
            y="view_count",
            color="device",
            title="Device Breakdown",
            labels={"device": "Device", "view_count": "View Count"},
        )
        fig3.update_layout(
            font=dict(family="Source Sans Pro, system-ui, sans-serif", size=14),
            title_font=dict(size=20),
        )
        st.plotly_chart(fig3, use_container_width=True)
    else:
        st.info(
            "No data available for the selected filters. "
            "Try expanding the date range or clearing genre filters."
        )
