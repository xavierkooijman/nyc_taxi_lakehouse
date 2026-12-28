# --- base ---
FROM apache/spark:4.1.4-scala2.13-java17-python3-ubuntu AS base

# --- jars ---
FROM base AS jars
USER root

ARG ICEBERG_VERSION=1.12.0
ARG SPARK_MAJOR=4.1
ARG SCALA=2.13
ARG ICEBERG_MVN=https://repo1.maven.org/maven2/org/apache/iceberg

ARG HADOOP_VERSION=3.4.2
ARG AWS_SDK_VERSION=2.29.52
ARG HADOOP_MVN=https://repo1.maven.org/maven2/org/apache/hadoop
ARG AWS_MVN=https://repo1.maven.org/maven2/software/amazon/awssdk

# Iceberg
ADD --chmod=644 ${ICEBERG_MVN}/iceberg-spark-runtime-${SPARK_MAJOR}_${SCALA}/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_MAJOR}_${SCALA}-${ICEBERG_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${ICEBERG_MVN}/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar /opt/spark/jars/


# Hadoop S3A and AWS SDK
ADD --chmod=644 ${HADOOP_MVN}/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${AWS_MVN}/bundle/${AWS_SDK_VERSION}/bundle-${AWS_SDK_VERSION}.jar /opt/spark/jars/

USER spark

# --- runtime ---
FROM jars AS runtime
USER root

# uv + python 3.14 + requirements
COPY --from=ghcr.io/astral-sh/uv:0.12.13 /uv /uvx /usr/local/bin/
ENV UV_PYTHON_INSTALL_DIR=/opt/python \
    UV_PROJECT_ENVIRONMENT=/opt/venv

WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv python install 3.14 \
 && uv sync --locked --no-dev --no-install-project

 ENV VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:/opt/spark/bin:${PATH}" \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/venv/bin/python \
    PYTHONPATH=/app/src

COPY docker/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY src/ /app/src
COPY config/ /app/config
RUN chown -R spark:spark /app

USER spark

# --- test ---
FROM runtime AS test

USER root

RUN uv sync --locked --no-install-project --no-dev --group test

COPY tests/ /app/tests/

ENV PYTHONPATH=/app/src:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip

USER spark