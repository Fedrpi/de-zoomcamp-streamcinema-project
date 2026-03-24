FROM apache/spark:3.5.8-java17-python3

USER root
# Bake all required JARs into the image to avoid re-downloading at every container start
RUN wget -q \
    "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.1/iceberg-spark-runtime-3.5_2.12-1.10.1.jar" \
    -O /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.10.1.jar && \
    wget -q "https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.8/spark-sql-kafka-0-10_2.12-3.5.8.jar" \
    -O /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.8.jar && \
    wget -q "https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.8/spark-token-provider-kafka-0-10_2.12-3.5.8.jar" \
    -O /opt/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.8.jar && \
    wget -q "https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar" \
    -O /opt/spark/jars/kafka-clients-3.4.1.jar && \
    wget -q "https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar" \
    -O /opt/spark/jars/commons-pool2-2.11.1.jar && \
    wget -q "https://repo1.maven.org/maven2/org/lz4/lz4-java/1.8.0/lz4-java-1.8.0.jar" \
    -O /opt/spark/jars/lz4-java-1.8.0.jar && \
    wget -q "https://repo1.maven.org/maven2/org/xerial/snappy/snappy-java/1.1.10.5/snappy-java-1.1.10.5.jar" \
    -O /opt/spark/jars/snappy-java-1.1.10.5.jar && \
    wget -q "https://repo1.maven.org/maven2/com/google/code/findbugs/jsr305/3.0.0/jsr305-3.0.0.jar" \
    -O /opt/spark/jars/jsr305-3.0.0.jar && \
    wget -q "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.10.1/iceberg-aws-bundle-1.10.1.jar" \
    -O /opt/spark/jars/iceberg-aws-bundle-1.10.1.jar
# git is needed by dbt deps to fetch packages
RUN apt-get update -qq && apt-get install -y -qq git > /dev/null 2>&1 && rm -rf /var/lib/apt/lists/*
# Install uv, then use it to install dbt-spark for Thrift Server access
RUN pip install --no-cache-dir uv && \
    uv pip install --system --no-cache "dbt-spark[PyHive]==1.10.1"
COPY ingest.py /opt/spark/work-dir/ingest.py
USER spark
