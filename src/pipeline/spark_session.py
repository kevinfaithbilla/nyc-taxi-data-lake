"""SparkSession factory configured for the active storage mode."""

from __future__ import annotations

from pyspark.sql import SparkSession

from pipeline.config import Settings, get_settings

HADOOP_AWS_PACKAGE = "org.apache.hadoop:hadoop-aws:3.3.4"


def get_spark(app_name: str = "nyc-taxi-pipeline", settings: Settings | None = None) -> SparkSession:
    settings = settings or get_settings()

    if settings.is_glue:
        # AWS Glue provides the cluster and native S3 access; only set session-level options.
        spark = (
            SparkSession.builder.appName(app_name)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .getOrCreate()
        )
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        return spark

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")  # TLC timestamps are naive NYC local time
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.showConsoleProgress", "false")
    )

    if settings.is_s3:
        if settings.spark_jars:  # baked into the Docker image
            builder = builder.config("spark.jars", settings.spark_jars)
        else:  # running outside Docker: let Spark fetch the connector from Maven
            builder = builder.config("spark.jars.packages", HADOOP_AWS_PACKAGE)
        builder = (
            builder.config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
            )
            .config("spark.hadoop.fs.s3a.fast.upload", "true")
        )
        if settings.s3_endpoint_url:  # S3-compatible server
            builder = (
                builder.config("spark.hadoop.fs.s3a.endpoint", settings.s3_endpoint_url)
                .config("spark.hadoop.fs.s3a.path.style.access", "true")
                .config(
                    "spark.hadoop.fs.s3a.connection.ssl.enabled",
                    str(settings.s3_endpoint_url.startswith("https")).lower(),
                )
            )
        else:  # AWS S3
            builder = builder.config(
                "spark.hadoop.fs.s3a.endpoint", f"s3.{settings.aws_region}.amazonaws.com"
            )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
