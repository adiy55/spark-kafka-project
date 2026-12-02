# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM maven:3.9.9-eclipse-temurin-11 AS jars
COPY docker/spark/connectors.pom.xml /tmp/connectors.pom.xml
# Cache downloads outside image layers; keep Hive's Hadoop 3.1.0 JARs separate
# from Spark's Hadoop 3.3.4 JARs.
RUN --mount=type=cache,target=/root/.m2,sharing=locked \
    mvn -B -f /tmp/connectors.pom.xml dependency:copy-dependencies \
      -DincludeScope=runtime -DoutputDirectory=/jars/spark \
      -DincludeArtifactIds=spark-sql-kafka-0-10_2.12,spark-token-provider-kafka-0-10_2.12,kafka-clients,commons-pool2,hadoop-aws,aws-java-sdk-bundle \
    && mvn -B -f /tmp/connectors.pom.xml dependency:copy@hive-jars \
      -DoutputDirectory=/jars/hive

FROM apache/hive:3.1.3 AS hive-metastore
USER root
# Fail visibly if this upstream tag ever changes its bundled Hadoop version.
RUN test -f /opt/hadoop/share/hadoop/common/hadoop-common-3.1.0.jar
COPY --from=jars /jars/hive/ /opt/hive/lib/
COPY docker/hive/hive-site.xml /opt/hive/conf/hive-site.xml
COPY --chmod=755 docker/hive/start-metastore.sh /usr/local/bin/start-metastore
USER hive
ENTRYPOINT ["/usr/local/bin/start-metastore"]

FROM python:3.10-slim-bookworm AS pyspark
COPY --from=eclipse-temurin:11-jre-jammy /opt/java/openjdk /opt/java/openjdk
COPY --from=ghcr.io/astral-sh/uv:0.12.1 /uv /usr/local/bin/uv
RUN apt-get update \
    && apt-get install -y --no-install-recommends git procps \
    && rm -rf /var/lib/apt/lists/*

# Keep the Linux virtual environment outside the mounted project directory.
ENV JAVA_HOME=/opt/java/openjdk \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_PYTHON_DOWNLOADS=never \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1 \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    SPARK_CONF_DIR=/opt/spark-conf \
    HADOOP_CONF_DIR=/opt/spark-conf \
    PATH=/opt/venv/bin:/opt/java/openjdk/bin:$PATH

WORKDIR /workspace
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --group dev --no-install-project

COPY --from=jars /jars/spark/ /opt/spark-connectors/

COPY docker/spark/core-site.xml /opt/spark-conf/core-site.xml
COPY docker/spark/hive-site.xml /opt/spark-conf/hive-site.xml
COPY docker/spark/spark-defaults.conf /opt/spark-conf/spark-defaults.conf
COPY docker/init_storage.py /usr/local/bin/init_storage.py

COPY .python-version README.md ./
COPY src/ ./src/
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --group dev

CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root", "--ServerApp.root_dir=/workspace"]
