import os
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

import pytest

# Spark's Python workers must use the same interpreter as the test runner
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
# Naive Python datetimes are converted using the process timezone; pin it to match Spark (UTC)
os.environ["TZ"] = "UTC"
time.tzset()

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

RAW_SCHEMA = T.StructType([
    T.StructField("VendorID", T.IntegerType()),
    T.StructField("tpep_pickup_datetime", T.TimestampType()),
    T.StructField("tpep_dropoff_datetime", T.TimestampType()),
    T.StructField("passenger_count", T.DoubleType()),
    T.StructField("trip_distance", T.DoubleType()),
    T.StructField("RatecodeID", T.DoubleType()),
    T.StructField("store_and_fwd_flag", T.StringType()),
    T.StructField("PULocationID", T.IntegerType()),
    T.StructField("DOLocationID", T.IntegerType()),
    T.StructField("payment_type", T.LongType()),
    T.StructField("fare_amount", T.DoubleType()),
    T.StructField("extra", T.DoubleType()),
    T.StructField("mta_tax", T.DoubleType()),
    T.StructField("tip_amount", T.DoubleType()),
    T.StructField("tolls_amount", T.DoubleType()),
    T.StructField("improvement_surcharge", T.DoubleType()),
    T.StructField("total_amount", T.DoubleType()),
    T.StructField("congestion_surcharge", T.DoubleType()),
    T.StructField("Airport_fee", T.DoubleType()),
])


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]").appName("tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def make_trip(pickup=datetime(2024, 1, 15, 8, 0), minutes=15.0, distance=3.0, fare=15.0,
              total=20.0, passengers=1.0, pu=161, do=237, vendor=1, tip=3.0, payment=1):
    dropoff = pickup + timedelta(minutes=minutes) if pickup is not None else None
    return (vendor, pickup, dropoff, passengers, distance, 1.0, "N", pu, do, payment,
            fare, 1.0, 0.5, tip, 0.0, 1.0, total, 2.5, 0.0)


@pytest.fixture
def raw_df(spark):
    def _build(rows):
        return spark.createDataFrame(rows, RAW_SCHEMA)
    return _build


@pytest.fixture
def zones_df(spark):
    return spark.createDataFrame(
        [("161", "Manhattan", "Midtown Center", "Yellow Zone"),
         ("237", "Manhattan", "Upper East Side South", "Yellow Zone"),
         ("132", "Queens", "JFK Airport", "Airports")],
        ["LocationID", "Borough", "Zone", "service_zone"],
    )
