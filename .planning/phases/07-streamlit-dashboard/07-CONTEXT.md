# Phase 7: Streamlit Dashboard - Context

**Gathered:** 2026-03-27 (discuss mode)
**Status:** Ready for planning

<domain>
## Phase Boundary

Three-page Streamlit dashboard at localhost:8501, reading Gold Iceberg tables via DuckDB iceberg extension with MinIO path-style S3 access. Pages and their required content are fully specified in DASH-01/02/03. Covers the `dashboard/` directory, docker-compose streamlit service completion, and DuckDB→Iceberg connectivity. Filtering, charting, and interactivity choices are in scope. New capabilities (ClickHouse serving, auth, real-time streaming) are out of scope.
</domain>

<decisions>
## Implementation Decisions

### App Structure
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

### Regional Page Visualization
- **D-03:** Plotly horizontal bar chart — top N countries by view count (no choropleth map)
- **D-04:** Below the bar chart: a table of top films filtered for the selected/highlighted country
- **Rationale:** Bar chart is simpler, reliable, no country name→ISO code normalization needed

### Interactivity Level
- **D-05:** Moderate interactivity — genre multiselect + date range picker on all three pages, plus page-specific controls:
  - Page 1 (Film Ratings): top-N slider (default 10, range 5–25), genre multiselect, date range
  - Page 2 (Viewing Trends): daily/weekly toggle, genre multiselect, date range picker
  - Page 3 (Regional Popularity): top-N country slider, genre multiselect, date range
- **D-06:** Filters applied via DuckDB SQL WHERE clauses — not post-query pandas filtering

### DuckDB ↔ MinIO Connection
- **D-07:** DuckDB reads Iceberg tables by direct path scan (no REST catalog) using the `iceberg` extension
- **D-08:** S3 config passed via `INSTALL iceberg; LOAD iceberg; SET s3_endpoint='minio:9000'; SET s3_use_ssl=false; SET s3_url_style='path'; SET s3_access_key_id=...; SET s3_secret_access_key=...` — values from environment variables matching docker-compose `.env`
- **D-09:** Iceberg warehouse base path: `s3://warehouse/` (matches MinIO bucket `warehouse` created by minio-init)

### Docker Service Completion
- **D-10:** Custom Dockerfile at `dashboard/Dockerfile` based on `python:3.11-slim` — installs `streamlit`, `duckdb`, `plotly`, `pandas`
- **D-11:** docker-compose streamlit service updated: build from `./dashboard`, command `streamlit run app.py --server.port 8501 --server.address 0.0.0.0`, env vars `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD` passed through, volume mount `./dashboard:/app`, depends_on `minio`
- **D-12:** Healthcheck updated to `curl -f http://localhost:8501/_stcore/health`

### Claude's Discretion
- Exact Plotly chart color scheme and layout aesthetics
- Caching strategy (st.cache_data TTL for DuckDB queries)
- Error handling for empty result sets (show informative message, not stack trace)
- Exact pandas aggregation for weekly grouping on Page 2
</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Requirements
- `.planning/REQUIREMENTS.md` §DASH-01, DASH-02, DASH-03 — exact chart types, data sources, and success criteria per page

### Roadmap
- `.planning/ROADMAP.md` §Phase 7 — success criteria (4 items) and key deliverables

### Gold Data Sources
- `dbt/models/gold/mart_film_metrics.sql` — schema: film_sk, film_id, title, genre, director, film_country, release_year, duration_min, catalog_rating, view_count, avg_completion_pct, unique_viewers, avg_rating, rating_count, latest_rating_ts, snapshot_date
- `dbt/models/gold/mart_viewing_trends.sql` — schema: view_date, genre, device, view_count, unique_viewers, avg_completion_pct, films_watched
- `dbt/models/gold/mart_regional_popularity.sql` — schema: view_date, user_country, film_id, title, genre, view_count, unique_viewers, avg_completion_pct, avg_rating

### Infrastructure
- `docker-compose.yml` §streamlit service — current stub to be replaced; MinIO credentials via env vars; network `streamcinema`
- `.env` — MINIO_ROOT_USER, MINIO_ROOT_PASSWORD values
</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- MinIO credentials: `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` from `.env` — same vars used by all other services, DuckDB config inherits these
- Network `streamcinema`: all services on same Docker network — streamlit can reach `minio:9000` directly
- Gold mart schemas: fully known from `dbt/models/gold/*.sql` — no schema discovery needed at runtime

### Established Patterns
- All services use `python:3.x-slim` base or `apache/spark:3.5` — slim image pattern consistent
- MinIO S3 path-style access used throughout (iceberg-rest, spark-streaming all set `s3.path-style-access=true`) — DuckDB equivalent is `s3_url_style='path'`
- Services receive secrets via docker-compose `environment:` block from `.env` — no secrets hardcoded

### Integration Points
- DuckDB reads Iceberg table paths like `iceberg_scan('s3://warehouse/gold/mart_film_metrics/')` — path matches MinIO bucket + dbt Iceberg write location
- Streamlit service is on `streamcinema` Docker network — `minio:9000` hostname resolves inside container
- The streamlit service stub already has port 8501:8501 mapped and is on the correct network
</code_context>

<specifics>
## Specific Ideas

- "Moderate interactivity" with genre multiselect + date range picker on all pages (user's explicit choice over minimal)
- Regional page: bar chart selected over choropleth map (reliability over visual impressiveness)
- Multi-page structure (pages/ dir) with separate .py files per page

No specific UI references provided — open to standard Streamlit + Plotly aesthetics.
</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope. Docker completion handled at Claude's discretion (D-10 through D-12).
</deferred>

---

*Phase: 07-streamlit-dashboard*
*Context gathered: 2026-03-27*
