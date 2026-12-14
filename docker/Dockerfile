# One image for every Python process in the stack: Airflow (scheduler, api-server,
# dag-processor), the Spark streaming job and the event generator. Spark runs in
# local mode inside these containers, so the image carries a JRE and the jars.
ARG AIRFLOW_VERSION=3.4.1
FROM eclipse-temurin:17-jre AS jre

FROM apache/airflow:${AIRFLOW_VERSION}-python3.11
ARG AIRFLOW_VERSION=3.4.1
ARG SPARK_VERSION=3.5.9
ARG ICEBERG_VERSION=1.10.1
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG POSTGRES_JDBC_VERSION=42.7.8

USER root
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
# Streaming checkpoints live on a named volume; it inherits this ownership when created.
RUN mkdir -p /opt/pulse/checkpoints && chown -R airflow:root /opt/pulse
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:$PATH

USER airflow
# Pin airflow in the same install so pip cannot up/downgrade it while resolving.
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      "pyspark==${SPARK_VERSION}" \
      "confluent-kafka==2.16.2" \
      "faker==40.69.0" \
      "trino==0.341.0"

# Iceberg, Kafka source and Postgres JDBC jars go straight into pyspark's jar dir,
# so no network access is needed when a job starts.
RUN set -eux; \
    JARS="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"; \
    M=https://repo1.maven.org/maven2; \
    for url in \
      "$M/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar" \
      "$M/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
      "$M/org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar" \
      "$M/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar" \
      "$M/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
      "$M/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar" \
      "$M/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar"; \
    do curl -fsSL -o "$JARS/$(basename "$url")" "$url"; done

COPY --chown=airflow:root pyproject.toml README.md /opt/pulse/
COPY --chown=airflow:root src /opt/pulse/src
RUN pip install --no-cache-dir --no-deps /opt/pulse

WORKDIR /opt/pulse
