# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM maven:3.9.16-eclipse-temurin-21 AS jars
COPY docker/spark/connectors.pom.xml /tmp/connectors.pom.xml
# Keep Hive's Hadoop 3.4.1 connectors separate from Spark's Hadoop 3.5.0 connectors.
RUN --mount=type=cache,target=/root/.m2,sharing=locked \
    mvn -B -f /tmp/connectors.pom.xml dependency:copy-dependencies \
      -DincludeScope=runtime -DoutputDirectory=/jars/spark \
      -DincludeArtifactIds=spark-sql-kafka-0-10_2.13,spark-token-provider-kafka-0-10_2.13,kafka-clients,commons-pool2,hadoop-aws,bundle,amazon-s3-encryption-client-java,analyticsaccelerator-s3,aws-crt \
    && mvn -B -f /tmp/connectors.pom.xml dependency:copy@hive-jars \
      -DoutputDirectory=/jars/hive

FROM apache/hive:standalone-metastore-4.1.0 AS hive-distribution
USER root
# Prune before COPY so obsolete libraries never enter the metastore's layers.
RUN rm -f /opt/hive/lib/postgresql-*.jar /opt/hive/lib/spark-*.jar \
    && rm -rf /opt/hive/hcatalog/share/webhcat
# Retain Hive's supported Java 17 runtime on a refreshed, native ARM/AMD base.
FROM eclipse-temurin:17-jre-jammy AS hive-metastore
USER root
RUN apt-get update \
    && apt-get upgrade -y \
    && apt-get install -y --no-install-recommends procps \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 1000 hive \
    && useradd --uid 1000 --gid hive --create-home hive
ENV HADOOP_HOME=/opt/hadoop \
    HIVE_HOME=/opt/hive \
    PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH
COPY --from=hive-distribution --chown=hive:hive /opt/hadoop /opt/hadoop
COPY --from=hive-distribution --chown=hive:hive /opt/hive /opt/hive
# Fail visibly if this upstream tag ever changes its bundled Hadoop version.
RUN test -f /opt/hadoop/share/hadoop/common/hadoop-common-3.4.1.jar
COPY --from=jars /jars/hive/ /opt/hive/lib/
COPY docker/hive/hive-site.xml /opt/hive/conf/hive-site.xml
COPY --chmod=755 docker/hive/start-metastore.sh /usr/local/bin/start-metastore
USER hive
WORKDIR /opt/hive
ENTRYPOINT ["/usr/local/bin/start-metastore"]

FROM python:3.14-slim-bookworm AS pyspark-base
COPY --from=eclipse-temurin:21-jre-jammy /opt/java/openjdk /opt/java/openjdk
COPY --from=ghcr.io/astral-sh/uv:0.13.10 /uv /usr/local/bin/uv
RUN apt-get update \
    && apt-get upgrade -y \
    && apt-get install -y --no-install-recommends procps \
    && rm -rf /var/lib/apt/lists/*
# uv creates the application environment; the base image's pip/setuptools are
# unused and carry their own vendored dependency trees.
RUN python -m pip uninstall -y setuptools pip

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
    uv sync --locked --no-default-groups --no-install-project

COPY --from=jars /jars/spark/ /opt/spark-connectors/

COPY docker/spark/core-site.xml /opt/spark-conf/core-site.xml
COPY docker/spark/spark-defaults.conf /opt/spark-conf/spark-defaults.conf
COPY docker/init_storage.py /usr/local/bin/init_storage.py

COPY .python-version README.md ./
COPY src/ ./src/
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-default-groups

FROM pyspark-base AS pyspark-dev
RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --group dev
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root", "--ServerApp.root_dir=/workspace"]

# The default build contains only application dependencies and no package manager.
FROM pyspark-base AS pyspark
RUN rm /usr/local/bin/uv \
    && groupadd --gid 10001 spark \
    && useradd --uid 10001 --gid spark --create-home --no-log-init spark \
    && install -d -o spark -g spark /workspace/spark-warehouse
ENV HOME=/home/spark
USER spark:spark
CMD ["sensor-enrichment"]
