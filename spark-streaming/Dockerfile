FROM apache/spark:3.5.8-java17-python3

USER root
RUN wget -q \
    "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.1/iceberg-spark-runtime-3.5_2.12-1.10.1.jar" \
    -O /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.10.1.jar
COPY ingest.py /opt/spark/work-dir/ingest.py
USER spark
