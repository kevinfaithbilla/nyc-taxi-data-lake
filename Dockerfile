# Airflow image with Java + PySpark + the Hadoop S3A connector,
# so Spark jobs can read and write s3a:// paths (hybrid mode: local Airflow writing to AWS S3).
FROM apache/airflow:2.10.5-python3.11

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
    && rm -rf /var/lib/apt/lists/* \
    # Works on both Intel (amd64) and Apple Silicon (arm64) machines
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /usr/lib/jvm/default-java

ENV JAVA_HOME=/usr/lib/jvm/default-java

# Hadoop S3A connector. Versions must match the Hadoop build bundled with PySpark 3.5.x (3.3.4).
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_BUNDLE_VERSION=1.12.262
RUN mkdir -p /opt/spark-jars \
    && curl -fsSL -o /opt/spark-jars/hadoop-aws-${HADOOP_AWS_VERSION}.jar \
       https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar \
    && curl -fsSL -o /opt/spark-jars/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar \
       https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar

ENV SPARK_JARS=/opt/spark-jars/hadoop-aws-3.3.4.jar,/opt/spark-jars/aws-java-sdk-bundle-1.12.262.jar

USER airflow

COPY requirements-airflow.txt /tmp/requirements-airflow.txt
# Re-pin Airflow so extra packages can never upgrade/downgrade it.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-airflow.txt
