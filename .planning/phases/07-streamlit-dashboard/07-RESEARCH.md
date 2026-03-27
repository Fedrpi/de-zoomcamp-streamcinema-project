# Phase 7: Streamlit Dashboard - Research

**Researched:** 2026-03-27
**Domain:** Streamlit multi-page app + DuckDB iceberg extension + MinIO S3 path-style access + Plotly
**Confidence:** HIGH (standard stack is well-documented; DuckDB iceberg path pitfalls verified against official issues)

---

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions

- **D-01:** Multi-page Streamlit using the `pages/` directory — each page is a separate `.py` file; Streamlit auto-generates sidebar navigation from filenames
- **D-02:** Directory layout:
  ```
  dashboard/
    app.py                      # entry point / landing redirect
    pages/
      1_Film_Ratings.py
      2_Viewing_Trends.py
      3_Regional_Popularity.py
    utils/
      db.py                     # DuckDB connection + iceberg config
      queries.py                # SQL query helpers per mart
  ```
- **D-03:** Plotly horizontal bar chart — top N countries by view count (no choropleth map)
- **D-04:** Below the bar chart: a table of top films filtered for the selected/highlighted country
- **D-05:** Moderate interactivity — genre multiselect + date range picker on all three pages, plus page-specific controls:
  - Page 1 (Film Ratings): top-N slider (default 10, range 5–25), genre multiselect, date range
  - Page 2 (Viewing Trends): daily/weekly toggle, genre multiselect, date range picker
  - Page 3 (Regional Popularity): top-N country slider, genre multiselect, date range
- **D-06:** Filters applied via DuckDB SQL WHERE clauses — not post-query pandas filtering
- **D-07:** DuckDB reads Iceberg tables by direct path scan (no REST catalog) using the `iceberg` extension
- **D-08:** S3 config passed via `INSTALL iceberg; LOAD iceberg; SET s3_endpoint='minio:9000'; SET s3_use_ssl=false; SET s3_url_style='path'; SET s3_access_key_id=...; SET s3_secret_access_key=...` — values from environment variables matching docker-compose `.env`
- **D-09:** Iceberg warehouse base path: `s3://warehouse/` (matches MinIO bucket `warehouse` created by minio-init)
- **D-10:** Custom Dockerfile at `dashboard/Dockerfile` based on `python:3.11-slim` — installs `streamlit`, `duckdb`, `plotly`, `pandas`
- **D-11:** docker-compose streamlit service updated: build from `./dashboard`, command `streamlit run app.py --server.port 8501 --server.address 0.0.0.0`, env vars `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD` passed through, volume mount `./dashboard:/app`, depends_on `minio`
- **D-12:** Healthcheck updated to `curl -f http://localhost:8501/_stcore/health`

### Claude's Discretion

- Exact Plotly chart color scheme and layout aesthetics
- Caching strategy (st.cache_data TTL for DuckDB queries)
- Error handling for empty result sets (show informative message, not stack trace)
- Exact pandas aggregation for weekly grouping on Page 2

### Deferred Ideas (OUT OF SCOPE)

None — discussion stayed within phase scope. Docker completion handled at Claude's discretion (D-10 through D-12).
</user_constraints>

---

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| DASH-01 | Film ratings analytics: top N films by avg rating + ratings distribution histogram. Source: `gold.mart_film_metrics` | DuckDB iceberg_scan path pattern; Plotly histogram + bar chart patterns documented |
| DASH-02 | Viewing trends: daily/weekly view volume chart + most-watched films + device breakdown. Source: `gold.mart_viewing_trends` | Weekly groupby via pandas resample; Plotly line + bar chart patterns documented |
| DASH-03 | Regional popularity: top films per country bar chart + regional view volume. Source: `gold.mart_regional_popularity` | Plotly horizontal bar chart; DuckDB GROUP BY + ORDER BY for aggregation |
</phase_requirements>

---

## Summary

Phase 7 is a pure-Python Streamlit dashboard with three pages reading from Iceberg Gold tables via DuckDB's iceberg extension. The full stack (Streamlit, DuckDB, Plotly, Pandas) is mature and well-documented as of 2026. The primary technical risk is the DuckDB iceberg extension's path resolution behavior: it defaults to looking for `version-hint.text` in the table directory and will fail if that file is absent. The safe mitigation is to point `iceberg_scan()` directly at a specific metadata JSON file rather than the table folder root, or to use `allow_moved_paths=true` combined with the folder path. The MinIO S3 legacy SET statements (confirmed via official MinIO + DuckDB docs) work correctly for this stack since this is a single-user internal dashboard.

The docker-compose stub is already present and on the `streamcinema` network. The service needs only: (a) a Dockerfile replacing the `image:` entry with a `build:` block, (b) the actual `streamlit run` command, and (c) env vars and healthcheck. The `dashboard/` directory does not yet exist and must be created from scratch.

**Primary recommendation:** Use DuckDB legacy SET-based S3 configuration (D-08) and point `iceberg_scan()` at the table folder path with `allow_moved_paths=true`. Cache the DuckDB connection per user session using `@st.cache_resource`. Use Plotly Express for all charts via `st.plotly_chart(fig, use_container_width=True)`.

---

## Standard Stack

### Core

| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| streamlit | 1.55.0 | Multi-page web UI framework | Latest stable; `pages/` dir support since 1.10; auto sidebar nav |
| duckdb | 1.5.1 | In-process SQL engine with iceberg extension | Native iceberg_scan; S3/MinIO path-style support; fastest local analytics |
| plotly | 6.6.0 | Interactive charts | First-class `st.plotly_chart()` integration; px.bar, px.histogram, px.line all needed |
| pandas | 2.x (latest) | DataFrame manipulation, weekly resampling | Standard Streamlit data layer; required for weekly groupby aggregation |

**Version verification:** All versions confirmed via `pip3 index versions` against PyPI on 2026-03-27. Streamlit 1.55.0 is latest stable. DuckDB 1.5.1 is latest stable. Plotly 6.6.0 is latest stable.

### Supporting

| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| python:3.11-slim | Docker base | Container base image | Matches project pattern (D-10); already used for other services |

### Alternatives Considered

| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| DuckDB legacy SET statements | CREATE SECRET / secrets manager | Secrets manager is safer but adds complexity; legacy SET is fine for single-user internal container |
| Plotly Express | Plotly Graph Objects | go.* gives more customization; px.* is sufficient for these chart types and cleaner code |
| @st.cache_resource per session | Global singleton connection | Global singleton causes concurrency bugs with multiple browser tabs; session-level is the DuckDB-recommended approach |

**Installation (Dockerfile):**
```dockerfile
FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir \
    streamlit==1.55.0 \
    duckdb==1.5.1 \
    plotly==6.6.0 \
    pandas
```

---

## Architecture Patterns

### Recommended Project Structure

```
dashboard/
├── Dockerfile              # python:3.11-slim + pip install
├── app.py                  # entry point — st.set_page_config + landing message
├── pages/
│   ├── 1_Film_Ratings.py   # DASH-01: top N films + ratings histogram
│   ├── 2_Viewing_Trends.py # DASH-02: view volume + device breakdown
│   └── 3_Regional_Popularity.py  # DASH-03: countries bar chart + film table
└── utils/
    ├── db.py               # DuckDB connection factory + iceberg config
    └── queries.py          # SQL query helpers per mart table
```

The `pages/` directory is automatically scanned by Streamlit. Files are sorted by numeric prefix: `1_`, `2_`, `3_`. The sidebar is generated automatically — no manual `st.sidebar` nav code needed.

### Pattern 1: DuckDB Connection Factory with iceberg_scan

**What:** Single function in `utils/db.py` creates and configures the DuckDB connection, cached at session level via `@st.cache_resource`. All S3 SET statements and extension loads happen once per session.

**When to use:** Every page imports `get_connection()` from `utils/db.py`. Never create a DuckDB connection inline on a page.

**Example:**
```python
# utils/db.py
# Source: https://duckdb.org/2025/03/28/using-duckdb-in-streamlit + https://min.io/blog/duckdb-and-minio-for-a-modern-data-stack
import os
import duckdb
import streamlit as st

@st.cache_resource(ttl=3600)
def get_connection():
    conn = duckdb.connect()
    conn.execute("INSTALL iceberg; LOAD iceberg;")
    conn.execute("INSTALL httpfs; LOAD httpfs;")
    conn.execute(f"SET s3_endpoint='minio:9000';")
    conn.execute("SET s3_use_ssl=false;")
    conn.execute("SET s3_url_style='path';")
    conn.execute(f"SET s3_access_key_id='{os.environ['MINIO_ROOT_USER']}';")
    conn.execute(f"SET s3_secret_access_key='{os.environ['MINIO_ROOT_PASSWORD']}';")
    conn.execute("SET s3_region='us-east-1';")
    return conn
```

### Pattern 2: iceberg_scan Path Resolution

**What:** `iceberg_scan()` accepts either a table folder path (with `allow_moved_paths=true`) or a direct `metadata/vN.metadata.json` path. For dbt-written Iceberg tables on an Iceberg REST catalog, the table directory is `s3://warehouse/<schema>/<table>/`. The metadata files live under `s3://warehouse/<schema>/<table>/metadata/`.

**When to use:** Default to folder path with `allow_moved_paths=true`. If DuckDB fails to find `version-hint.text`, fall back to direct metadata.json scan (see Pitfall 1).

**Example:**
```python
# utils/queries.py
# Source: https://duckdb.org/docs/stable/core_extensions/iceberg/overview
FILM_METRICS_PATH = "s3://warehouse/gold/mart_film_metrics"
VIEWING_TRENDS_PATH = "s3://warehouse/gold/mart_viewing_trends"
REGIONAL_POPULARITY_PATH = "s3://warehouse/gold/mart_regional_popularity"

def get_film_metrics(conn, top_n: int, genres: list, start_date, end_date):
    genre_filter = ""
    if genres:
        genre_list = ", ".join(f"'{g}'" for g in genres)
        genre_filter = f"AND genre IN ({genre_list})"
    query = f"""
    SELECT title, genre, avg_rating, rating_count, view_count
    FROM iceberg_scan('{FILM_METRICS_PATH}', allow_moved_paths=true)
    WHERE 1=1
      {genre_filter}
    ORDER BY avg_rating DESC
    LIMIT {top_n}
    """
    return conn.execute(query).df()
```

### Pattern 3: Streamlit Page Structure

**What:** Each page file imports the connection, builds sidebar filters, calls query helpers, renders charts.

**When to use:** All three pages follow this structure.

**Example:**
```python
# pages/1_Film_Ratings.py
# Source: https://docs.streamlit.io/develop/api-reference/charts/st.plotly_chart
import streamlit as st
import plotly.express as px
from utils.db import get_connection
from utils.queries import get_film_metrics, get_rating_distribution

st.set_page_config(page_title="Film Ratings", layout="wide")
st.title("Film Ratings Analytics")

conn = get_connection()

with st.sidebar:
    top_n = st.slider("Top N Films", min_value=5, max_value=25, value=10)
    genres = st.multiselect("Genre", options=get_genre_list(conn))
    date_range = st.date_input("Date Range", value=[...])

df = get_film_metrics(conn, top_n=top_n, genres=genres, ...)

fig = px.bar(df, x="avg_rating", y="title", orientation="h",
             title=f"Top {top_n} Films by Average Rating")
st.plotly_chart(fig, use_container_width=True)
```

### Pattern 4: Plotly Chart Types per Page

| Page | Chart | Plotly function |
|------|-------|-----------------|
| 1 Film Ratings | Top N films horizontal bar | `px.bar(..., orientation='h')` |
| 1 Film Ratings | Rating distribution histogram | `px.histogram(df, x='avg_rating', nbins=10)` |
| 2 Viewing Trends | Daily/weekly view volume line | `px.line(df, x='view_date', y='view_count')` |
| 2 Viewing Trends | Most-watched films bar | `px.bar(df, x='title', y='view_count')` |
| 2 Viewing Trends | Device breakdown bar | `px.bar(df, x='device', y='view_count', color='device')` |
| 3 Regional Popularity | Top N countries horizontal bar | `px.bar(df, x='view_count', y='user_country', orientation='h')` |

### Pattern 5: Weekly Groupby for Page 2

**What:** `mart_viewing_trends` has `view_date` at daily granularity. Page 2 needs a daily/weekly toggle. Weekly aggregation is done on the pandas DataFrame returned by DuckDB.

**When to use:** When daily/weekly toggle is set to "Weekly" by the user.

**Example:**
```python
# pages/2_Viewing_Trends.py
if granularity == "Weekly":
    df['view_date'] = pd.to_datetime(df['view_date'])
    df = df.set_index('view_date').resample('W').sum().reset_index()
```

### Anti-Patterns to Avoid

- **Global DuckDB connection at module level:** `conn = duckdb.connect()` at the top of a page file will create a new connection on every Streamlit rerun. Always use `@st.cache_resource`.
- **Hardcoded credentials in Python source:** Read `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD` from `os.environ` — never inline strings.
- **Post-query pandas filtering with large dataframes:** All WHERE/LIMIT clauses belong in the DuckDB SQL query (D-06), not in pandas.
- **Pointing iceberg_scan at `s3://warehouse/gold/mart_film_metrics/data/`:** The scan must point at the table root (or specific metadata JSON), not the data subdirectory.

---

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Sidebar page navigation | Custom `st.sidebar.radio` routing | `pages/` directory auto-navigation | Built into Streamlit; adding `st.navigation()` anywhere disables pages/ auto-nav |
| S3 request signing | Custom HMAC/Signature V4 | DuckDB httpfs extension | httpfs handles AWS SigV4 signing internally |
| Chart rendering | matplotlib/raw HTML | `st.plotly_chart(fig, use_container_width=True)` | Plotly charts are interactive out-of-the-box; matplotlib is static |
| Session state for filters | `st.session_state` manual management | `st.sidebar` widget return values | Widget values are already session-scoped; no manual session_state needed for simple filters |
| JSON metadata path discovery | Custom S3 listing to find latest metadata.json | `iceberg_scan(path, allow_moved_paths=true)` | Extension handles version resolution internally |

**Key insight:** Streamlit's pages/ directory, widget state management, and caching abstractions eliminate the most error-prone custom scaffolding. DuckDB's httpfs handles all S3 authentication complexity.

---

## Common Pitfalls

### Pitfall 1: version-hint.text Missing → iceberg_scan Fails

**What goes wrong:** `IO Error: Cannot open file 's3://warehouse/gold/mart_film_metrics/metadata/version-hint.text': 404 (Not Found)`

**Why it happens:** By default, `iceberg_scan(folder_path)` looks for `version-hint.text` to determine the active metadata version. Some Iceberg writers (Spark + REST catalog) may or may not write this file depending on version.

**How to avoid:** Use `allow_moved_paths=true` parameter: `iceberg_scan('s3://warehouse/gold/mart_film_metrics', allow_moved_paths=true)`. If that still fails, fall back to pointing directly at the latest metadata JSON: `iceberg_scan('s3://warehouse/gold/mart_film_metrics/metadata/v1.metadata.json')`.

**Warning signs:** `IO Error: 404 (Not Found)` for a `version-hint.text` path in DuckDB output.

### Pitfall 2: s3_endpoint Must Not Include Protocol Prefix

**What goes wrong:** DuckDB S3 connects to `http://minio:9000` literally (treating the schema as part of the hostname), causing `Connection refused` or DNS errors.

**Why it happens:** `SET s3_endpoint` expects only the host:port, no `http://` or `https://` prefix. The MinIO blog post explicitly warns: "Remove the 'http' from your endpoint."

**How to avoid:** Always set `SET s3_endpoint='minio:9000'` not `SET s3_endpoint='http://minio:9000'`.

**Warning signs:** `Connection refused` on MinIO port, or DuckDB trying to resolve `http` as a hostname.

### Pitfall 3: httpfs Extension Not Loaded Before iceberg Extension

**What goes wrong:** `iceberg_scan` fails with `Extension "httpfs" not found` or S3 path not recognized.

**Why it happens:** The iceberg extension depends on httpfs for S3 I/O but does not auto-load httpfs in all DuckDB versions.

**How to avoid:** Always load both: `INSTALL httpfs; LOAD httpfs; INSTALL iceberg; LOAD iceberg;` — in that order.

**Warning signs:** `Extension not found` or `Unable to open URL` errors when calling iceberg_scan on an s3:// path.

### Pitfall 4: DuckDB Connection Not Closed Between Runs → Cache State Corruption

**What goes wrong:** Streamlit reruns accumulate SET statements or cause thread-safety issues with a shared global connection.

**Why it happens:** DuckDB in-memory connections are not thread-safe. Using a module-level singleton across Streamlit reruns can cause state leakage.

**How to avoid:** Use `@st.cache_resource(ttl=3600)` on the connection factory. This creates one connection per session and refreshes it hourly. Never use a module-level `conn = duckdb.connect()`.

**Warning signs:** Filter changes not reflected in query results, or unexpected data from previous run appearing.

### Pitfall 5: `st.navigation()` Call Disables pages/ Directory Auto-Navigation

**What goes wrong:** Adding `st.navigation(...)` anywhere in the app (even in app.py) completely disables the automatic `pages/` directory page listing for all sessions.

**Why it happens:** Streamlit uses `st.navigation` as an explicit override mode — the two systems are mutually exclusive.

**How to avoid:** Do not call `st.navigation()` anywhere. Use only the `pages/` directory convention (D-01/D-02).

**Warning signs:** Pages disappear from sidebar after adding `st.navigation()`.

### Pitfall 6: curl Not Present in python:3.11-slim for Healthcheck

**What goes wrong:** Healthcheck `curl -f http://localhost:8501/_stcore/health` fails with `exec: curl: not found`.

**Why it happens:** `python:3.11-slim` does not include curl by default.

**How to avoid:** Add `RUN apt-get update && apt-get install -y curl && rm -rf /var/lib/apt/lists/*` to the Dockerfile, OR change the healthcheck to use Python: `python3 -c "import urllib.request; urllib.request.urlopen('http://localhost:8501/_stcore/health')"`.

**Warning signs:** Streamlit service shows unhealthy in `docker-compose ps` immediately after start.

### Pitfall 7: Volume Mount Overwrites /app Before pip Installs Completed

**What goes wrong:** `./dashboard:/app` volume mount in docker-compose replaces the pip-installed packages in `/app` (if any packages were installed to `/app`).

**Why it happens:** Docker volume mounts shadow the image filesystem at the mount point. If the Dockerfile installs packages into `/app`, the mount hides them.

**How to avoid:** Install packages system-wide (to `/usr/local/lib/python...`), not to `/app`. The `pip install` in the Dockerfile with no `--target` flag installs to the system Python path, which is unaffected by the `/app` mount. The volume mount only adds the source code, not the libraries.

**Warning signs:** `ModuleNotFoundError: No module named 'streamlit'` inside the running container despite the Dockerfile `RUN pip install streamlit`.

---

## Code Examples

Verified patterns from official sources:

### DuckDB + MinIO S3 Configuration (Legacy SET)
```python
# Source: https://min.io/blog/duckdb-and-minio-for-a-modern-data-stack
#         https://duckdb.org/docs/stable/core_extensions/httpfs/s3api_legacy_authentication
import os
import duckdb
import streamlit as st

@st.cache_resource(ttl=3600)
def get_connection():
    conn = duckdb.connect()
    conn.execute("INSTALL httpfs; LOAD httpfs;")
    conn.execute("INSTALL iceberg; LOAD iceberg;")
    conn.execute("SET s3_region='us-east-1';")
    conn.execute("SET s3_url_style='path';")
    conn.execute("SET s3_use_ssl=false;")
    conn.execute(f"SET s3_endpoint='minio:9000';")
    conn.execute(f"SET s3_access_key_id='{os.environ['MINIO_ROOT_USER']}';")
    conn.execute(f"SET s3_secret_access_key='{os.environ['MINIO_ROOT_PASSWORD']}';")
    return conn
```

### iceberg_scan with allow_moved_paths
```python
# Source: https://duckdb.org/docs/stable/core_extensions/iceberg/overview
df = conn.execute("""
    SELECT *
    FROM iceberg_scan('s3://warehouse/gold/mart_film_metrics', allow_moved_paths=true)
    WHERE genre = 'Action'
    ORDER BY avg_rating DESC
    LIMIT 10
""").df()
```

### Streamlit Horizontal Bar Chart
```python
# Source: https://docs.streamlit.io/develop/api-reference/charts/st.plotly_chart
import plotly.express as px
fig = px.bar(
    df,
    x="avg_rating",
    y="title",
    orientation="h",
    title="Top Films by Average Rating",
    labels={"avg_rating": "Average Rating", "title": "Film"},
    color="avg_rating",
    color_continuous_scale="Blues",
)
fig.update_layout(yaxis={"categoryorder": "total ascending"})
st.plotly_chart(fig, use_container_width=True)
```

### Streamlit Histogram
```python
# Source: https://docs.streamlit.io/develop/api-reference/charts/st.plotly_chart
import plotly.express as px
fig = px.histogram(
    df,
    x="avg_rating",
    nbins=10,
    title="Ratings Distribution",
    labels={"avg_rating": "Average Rating"},
    range_x=[1, 5],
)
st.plotly_chart(fig, use_container_width=True)
```

### Streamlit Line Chart (Viewing Trends)
```python
# Source: https://docs.streamlit.io/develop/api-reference/charts/st.plotly_chart
import plotly.express as px
fig = px.line(
    df,
    x="view_date",
    y="view_count",
    color="genre",
    title="Daily View Volume by Genre",
    labels={"view_date": "Date", "view_count": "Views"},
)
st.plotly_chart(fig, use_container_width=True)
```

### Weekly Resample in Pandas
```python
# Source: pandas resample documentation
import pandas as pd
if granularity == "Weekly":
    df["view_date"] = pd.to_datetime(df["view_date"])
    df = (
        df.set_index("view_date")
        .resample("W")
        .agg({"view_count": "sum", "unique_viewers": "sum", "films_watched": "sum"})
        .reset_index()
    )
```

### docker-compose Streamlit Service (Replacement)
```yaml
# Replaces the placeholder stub in docker-compose.yml
streamlit:
  build:
    context: ./dashboard
  command: >
    streamlit run app.py
    --server.port 8501
    --server.address 0.0.0.0
  environment:
    MINIO_ROOT_USER: ${MINIO_ROOT_USER}
    MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD}
  ports:
    - "8501:8501"
  volumes:
    - ./dashboard:/app
  depends_on:
    minio:
      condition: service_healthy
  healthcheck:
    test: ["CMD-SHELL", "curl -f http://localhost:8501/_stcore/health || exit 1"]
    interval: 15s
    timeout: 10s
    retries: 5
    start_period: 30s
  networks:
    - streamcinema
```

### Dockerfile
```dockerfile
FROM python:3.11-slim
RUN apt-get update && apt-get install -y curl && rm -rf /var/lib/apt/lists/*
WORKDIR /app
RUN pip install --no-cache-dir \
    streamlit==1.55.0 \
    "duckdb==1.5.1" \
    plotly==6.6.0 \
    pandas
```

---

## Gold Table Schemas (Confirmed from SQL sources)

These are the exact column names available to DuckDB queries — no runtime schema discovery needed.

### mart_film_metrics
`film_sk, film_id, title, genre, director, film_country, release_year, duration_min, catalog_rating, view_count, avg_completion_pct, unique_viewers, avg_rating, rating_count, latest_rating_ts, snapshot_date`

Partitioned by `snapshot_date`. Query should filter `WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM iceberg_scan(...))` to get the latest metrics only.

### mart_viewing_trends
`view_date, genre, device, view_count, unique_viewers, avg_completion_pct, films_watched`

Partitioned by `view_date`. Device values are from the raw data: likely `mobile`, `desktop`, `tv`, `tablet` (from DATA-03 spec). Date range filter maps directly to `WHERE view_date BETWEEN :start AND :end`.

### mart_regional_popularity
`view_date, user_country, film_id, title, genre, view_count, unique_viewers, avg_completion_pct, avg_rating`

Partitioned by `view_date`. Page 3 needs to aggregate over `user_country` to get total view counts per country, and separately pivot to top films per selected country.

---

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| Streamlit single-file + `st.sidebar.radio` navigation | `pages/` directory auto-nav | Streamlit 1.10 (2022) | No routing code needed; sidebar generated automatically |
| `SET s3_*` legacy variables | `CREATE SECRET` secrets manager | DuckDB 0.10+ | Secrets manager is safer; but legacy SET still works and is simpler for containers |
| `st.cache(allow_output_mutation=True)` | `@st.cache_resource` | Streamlit 1.18 (2023) | `@st.cache` fully removed; must use `@st.cache_resource` for connections |
| Plotly `iplot()` / `offline.plot()` | `st.plotly_chart(fig)` | Streamlit ~0.8x | Native integration; no Plotly offline mode needed |

**Deprecated/outdated:**
- `@st.cache`: fully removed since Streamlit 1.18 — use `@st.cache_resource` for connections, `@st.cache_data` for data
- `st.beta_expander`, `st.beta_columns`: removed — use `st.expander`, `st.columns`
- DuckDB `SET s3_*` variables: not deprecated, but DuckDB docs recommend CREATE SECRET for new code

---

## Open Questions

1. **Iceberg path for dbt-Spark tables on this REST catalog: does `version-hint.text` exist?**
   - What we know: dbt-spark writes Iceberg tables via the REST catalog. The REST catalog manages metadata pointers server-side. Some implementations write `version-hint.text`, others don't.
   - What's unclear: Whether the tabulario/iceberg-rest 1.6.0 + dbt-spark combination in this project writes `version-hint.text` to MinIO.
   - Recommendation: In Wave 1 (connectivity task), test `iceberg_scan('s3://warehouse/gold/mart_film_metrics', allow_moved_paths=true)` first. If it fails with 404 on `version-hint.text`, switch to listing MinIO metadata folder and finding the latest `.metadata.json` file, then hardcode the path pattern or use a helper function.

2. **mart_film_metrics: Multiple snapshot_date partitions — which to query?**
   - What we know: The mart is materialized as `table` with `partition_by=['snapshot_date']` and `CURRENT_DATE()` as the value. Each daily dbt run creates a new partition.
   - What's unclear: Whether queries should filter to latest snapshot_date or aggregate across all dates.
   - Recommendation: Filter to `MAX(snapshot_date)` — the mart is designed as a point-in-time snapshot; aggregating across dates would double-count films.

3. **DuckDB 1.5.1 iceberg extension: does it bundle httpfs or require separate install?**
   - What we know: DuckDB docs state iceberg "works together with the httpfs extension." In DuckDB 1.0+, core extensions auto-install on first use.
   - What's unclear: Whether `INSTALL iceberg` transitively installs httpfs, or if explicit `INSTALL httpfs` is required.
   - Recommendation: Explicitly install both (`INSTALL httpfs; INSTALL iceberg;`) to be safe. This is idempotent and adds negligible overhead.

---

## Environment Availability

| Dependency | Required By | Available | Version | Fallback |
|------------|------------|-----------|---------|----------|
| Python 3.11 | Dockerfile base, local dev | Host: 3.11.4 | 3.11.4 | — |
| pip | Package install in Dockerfile | 23.0.1 | 23.0.1 | — |
| Docker + Compose | Container build and run | Docker 29.2.1, Compose 5.0.2 | as noted | — |
| streamlit | Python package (in container) | Not installed on host | 1.55.0 (PyPI) | — |
| duckdb | Python package (in container) | Not installed on host | 1.5.1 (PyPI) | — |
| plotly | Python package (in container) | Not installed on host | 6.6.0 (PyPI) | — |
| curl | Healthcheck in container | Host: 8.7.1 | 8.7.1 | python3 urllib fallback |
| minio:9000 | DuckDB S3 reads | Available when stack is running | — | — |

**Missing dependencies with no fallback:** None — all packages install via pip during `docker build`.

**Missing dependencies with fallback:** `curl` in container — will need `apt-get install curl` in Dockerfile (see Pitfall 6), or healthcheck changed to Python urllib.

---

## Validation Architecture

### Test Framework

| Property | Value |
|----------|-------|
| Framework | None established for this project — no pytest.ini or tests/ directory found |
| Config file | None — Wave 0 gap |
| Quick run command | `docker compose exec streamlit python3 -c "import streamlit, duckdb, plotly; print('OK')"` |
| Full suite command | `docker compose exec streamlit python3 -m pytest /app/tests/ -x` (after Wave 0 creates tests/) |

### Phase Requirements → Test Map

| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|-------------------|-------------|
| DASH-01 | DuckDB can read mart_film_metrics via iceberg_scan | smoke | `docker compose exec streamlit python3 /app/tests/test_connectivity.py` | ❌ Wave 0 |
| DASH-01 | Top N films by avg_rating returns N rows | smoke | included in test_connectivity.py | ❌ Wave 0 |
| DASH-02 | DuckDB can read mart_viewing_trends via iceberg_scan | smoke | included in test_connectivity.py | ❌ Wave 0 |
| DASH-03 | DuckDB can read mart_regional_popularity via iceberg_scan | smoke | included in test_connectivity.py | ❌ Wave 0 |
| DASH-01/02/03 | Streamlit app starts and healthcheck passes | integration | `curl -f http://localhost:8501/_stcore/health` | ❌ Wave 0 |
| DASH-01/02/03 | All three pages render without Python exceptions | manual | Browser visit to pages | manual only |

### Sampling Rate
- **Per task commit:** `docker compose exec streamlit python3 -c "import streamlit, duckdb, plotly; print('imports OK')"`
- **Per wave merge:** `docker compose exec streamlit python3 /app/tests/test_connectivity.py` + healthcheck
- **Phase gate:** All three pages accessible in browser with data populated before `/gsd:verify-work`

### Wave 0 Gaps
- [ ] `dashboard/tests/test_connectivity.py` — covers DASH-01, DASH-02, DASH-03 DuckDB iceberg_scan connectivity
- [ ] Framework: no pytest needed for smoke tests; plain Python assertions sufficient

---

## Sources

### Primary (HIGH confidence)
- [DuckDB Iceberg Extension Overview](https://duckdb.org/docs/stable/core_extensions/iceberg/overview) — iceberg_scan syntax, allow_moved_paths parameter
- [DuckDB S3 Iceberg Import Guide](https://duckdb.org/docs/stable/guides/network_cloud_storage/s3_iceberg_import) — S3 path syntax, CREATE SECRET for S3
- [DuckDB Legacy S3 Authentication](https://duckdb.org/docs/stable/core_extensions/httpfs/s3api_legacy_authentication) — complete SET variable list: s3_endpoint, s3_url_style, s3_use_ssl, s3_access_key_id, s3_secret_access_key, s3_region
- [Streamlit pages/ Directory Docs](https://docs.streamlit.io/develop/concepts/multipage-apps/pages-directory) — file naming conventions, auto-nav behavior, st.navigation exclusion
- [Streamlit st.plotly_chart API](https://docs.streamlit.io/develop/api-reference/charts/st.plotly_chart) — use_container_width, theme parameter

### Secondary (MEDIUM confidence)
- [MinIO DuckDB Blog Post](https://min.io/blog/duckdb-and-minio-for-a-modern-data-stack) — confirmed endpoint must omit `http://`; SET s3_url_style='path' required; verified 2026-03-27
- [DuckDB Using DuckDB in Streamlit (Official DuckDB Blog)](https://duckdb.org/2025/03/28/using-duckdb-in-streamlit) — st.cache_resource session-level pattern; TTL=1h; max_entries=2; verified 2026-03-27
- [duckdb-iceberg GitHub Issue #29: version-hint.text](https://github.com/duckdb/duckdb-iceberg/issues/29) — version-hint.text pitfall documented by users

### Tertiary (LOW confidence)
- [duckdb-iceberg GitHub Issue #80: S3 SECRET SCOPE](https://github.com/duckdb/duckdb-iceberg/issues/80) — CREATE SECRET SCOPE not recognized by iceberg_scan in some versions; only relevant if switching from legacy SET to CREATE SECRET

---

## Metadata

**Confidence breakdown:**
- Standard stack (Streamlit/DuckDB/Plotly versions): HIGH — verified against PyPI on 2026-03-27
- DuckDB iceberg_scan MinIO path-style S3 SET statements: HIGH — confirmed via official MinIO blog + DuckDB legacy auth docs
- iceberg_scan path resolution / version-hint.text pitfall: HIGH — confirmed via multiple GitHub issues + official docs
- Architecture patterns (pages/ dir, cache_resource): HIGH — verified against official Streamlit docs
- Iceberg table path on this specific stack (dbt-spark + tabulario REST): MEDIUM — path structure `s3://warehouse/gold/<table>` inferred from project config; exact metadata file presence requires runtime verification

**Research date:** 2026-03-27
**Valid until:** 2026-04-27 (stable ecosystem; DuckDB releases frequently but 1.5.1 is pinned)
