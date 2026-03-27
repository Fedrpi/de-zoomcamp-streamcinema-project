import streamlit as st
import plotly.express as px
from utils.db import get_connection
from utils.queries import get_country_views, get_country_films, get_genre_list, get_date_range

st.set_page_config(page_title="Regional Popularity", layout="wide")
st.title("Regional Popularity")

conn = get_connection()

# --- Sidebar filters ---
with st.sidebar:
    top_n = st.slider("Top N Countries", min_value=5, max_value=25, value=10)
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
    country_df = get_country_views(conn, top_n=top_n, genres=genres, start_date=start_date, end_date=end_date)
except Exception as e:
    st.error(
        "Could not load data. The data warehouse may be unavailable or still initialising. "
        "Check that all services are running with `make status`, then reload this page."
    )
    st.exception(e)
    st.stop()

# --- Layout: bar chart (left) + country selector + film table (right) ---
col1, col2 = st.columns([2, 1])

with col1:
    if country_df.empty:
        st.info(
            "No data available for the selected filters. "
            "Try expanding the date range or clearing genre filters."
        )
    else:
        fig = px.bar(
            country_df,
            x="view_count",
            y="user_country",
            orientation="h",
            title=f"Top {top_n} Countries by View Count",
            labels={"view_count": "View Count", "user_country": "Country"},
            color="view_count",
            color_continuous_scale="Blues",
        )
        fig.update_layout(
            yaxis={"categoryorder": "total ascending"},
            font=dict(family="Source Sans Pro, system-ui, sans-serif", size=14),
            title_font=dict(size=20),
        )
        st.plotly_chart(fig, use_container_width=True)

with col2:
    if not country_df.empty:
        selected_country = st.selectbox(
            "Select Country",
            options=country_df["user_country"].tolist(),
            index=0,
        )
        st.subheader(f"Top Films in {selected_country}")

        try:
            films_df = get_country_films(
                conn,
                country=selected_country,
                genres=genres,
                start_date=start_date,
                end_date=end_date,
            )
        except Exception as e:
            st.error(
                "Could not load data. The data warehouse may be unavailable or still initialising. "
                "Check that all services are running with `make status`, then reload this page."
            )
            st.exception(e)
            films_df = None

        if films_df is not None:
            if films_df.empty:
                st.caption("No films to display for the current selection.")
            else:
                st.dataframe(
                    films_df,
                    use_container_width=True,
                    hide_index=True,
                    column_config={
                        "title": "Film Title",
                        "genre": "Genre",
                        "view_count": st.column_config.NumberColumn("Views", format="%d"),
                        "avg_rating": st.column_config.NumberColumn("Avg Rating", format="%.1f"),
                    },
                )
