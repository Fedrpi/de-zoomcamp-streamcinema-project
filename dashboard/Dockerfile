FROM python:3.11-slim
RUN apt-get update && apt-get install -y curl && rm -rf /var/lib/apt/lists/*
WORKDIR /app
RUN pip install --no-cache-dir \
    streamlit==1.55.0 \
    "duckdb==1.5.1" \
    plotly==6.6.0 \
    pandas \
    pytest
COPY . .
