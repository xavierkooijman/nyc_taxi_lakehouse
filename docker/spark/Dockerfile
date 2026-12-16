FROM apache/spark:3.5.6-scala2.12-java17-python3-ubuntu

USER root

ARG ICEBERG_VERSION=1.9.0
ARG SPARK_MAJOR=3.5
ARG SCALA=2.12
ARG ICEBERG_MVN=https://repo1.maven.org/maven2/org/apache/iceberg

ARG HADOOP_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262
ARG HADOOP_MVN=https://repo1.maven.org/maven2/org/apache/hadoop
ARG AWS_MVN=https://repo1.maven.org/maven2/com/amazonaws

# Iceberg
ADD --chmod=644 ${ICEBERG_MVN}/iceberg-spark-runtime-${SPARK_MAJOR}_${SCALA}/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_MAJOR}_${SCALA}-${ICEBERG_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${ICEBERG_MVN}/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar /opt/spark/jars/


# Hadoop S3A and AWS SDK
ADD --chmod=644 ${HADOOP_MVN}/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${AWS_MVN}/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar /opt/spark/jars/

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

USER spark