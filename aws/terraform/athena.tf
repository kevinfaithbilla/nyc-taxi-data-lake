# Glue Data Catalog tables over the lake, queried with Athena.
# Partition projection: Athena works out year=/month= partitions itself, so no crawlers
# or MSCK REPAIR are needed when new months land.

locals {
  tables = {
    yellow_trips = {
      prefix = "processed/yellow_trips"
      columns = {
        vendor_id             = "int"
        pickup_ts             = "timestamp"
        dropoff_ts            = "timestamp"
        pickup_date           = "date"
        pickup_hour           = "int"
        pickup_day_of_week    = "string"
        is_weekend            = "boolean"
        pickup_location_id    = "int"
        pickup_borough        = "string"
        pickup_zone           = "string"
        dropoff_location_id   = "int"
        dropoff_borough       = "string"
        dropoff_zone          = "string"
        passenger_count       = "int"
        trip_distance         = "double"
        trip_duration_min     = "double"
        avg_speed_mph         = "double"
        rate_code_id          = "int"
        payment_type          = "int"
        payment_type_desc     = "string"
        fare_amount           = "double"
        extra                 = "double"
        mta_tax               = "double"
        tip_amount            = "double"
        tip_pct               = "double"
        tolls_amount          = "double"
        improvement_surcharge = "double"
        congestion_surcharge  = "double"
        airport_fee           = "double"
        total_amount          = "double"
        store_and_fwd_flag    = "string"
      }
    }
    daily_trip_metrics = {
      prefix = "curated/daily_trip_metrics"
      columns = {
        pickup_date        = "date"
        pickup_day_of_week = "string"
        is_weekend         = "boolean"
        trips              = "bigint"
        total_revenue      = "double"
        avg_fare           = "double"
        avg_distance_miles = "double"
        avg_duration_min   = "double"
        avg_speed_mph      = "double"
        avg_tip_pct        = "double"
        passengers         = "bigint"
      }
    }
    zone_hourly_demand = {
      prefix = "curated/zone_hourly_demand"
      columns = {
        pickup_borough   = "string"
        pickup_zone      = "string"
        pickup_hour      = "int"
        trips            = "bigint"
        avg_total_amount = "double"
        avg_duration_min = "double"
      }
    }
    payment_type_summary = {
      prefix = "curated/payment_type_summary"
      columns = {
        payment_type      = "int"
        payment_type_desc = "string"
        trips             = "bigint"
        total_revenue     = "double"
        avg_tip_pct       = "double"
      }
    }
  }
}

resource "aws_glue_catalog_database" "lake" {
  name        = replace("${var.project}_lake", "-", "_")
  description = "NYC taxi data lake (processed + curated layers)"
}

resource "aws_glue_catalog_table" "lake" {
  for_each = local.tables

  name          = each.key
  database_name = aws_glue_catalog_database.lake.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                    = "TRUE"
    classification              = "parquet"
    "projection.enabled"        = "true"
    "projection.year.type"      = "integer"
    "projection.year.range"     = "2009,2035"
    "projection.month.type"     = "integer"
    "projection.month.range"    = "1,12"
    "projection.month.digits"   = "2"
    "storage.location.template" = "s3://${aws_s3_bucket.lake.id}/${each.value.prefix}/year=$${year}/month=$${month}"
  }

  partition_keys {
    name = "year"
    type = "string"
  }
  partition_keys {
    name = "month"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lake.id}/${each.value.prefix}/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    dynamic "columns" {
      for_each = each.value.columns
      content {
        name = columns.key
        type = columns.value
      }
    }
  }
}

resource "aws_athena_workgroup" "lake" {
  name          = "${var.project}-workgroup"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    # Safety net: no single query may scan more than 1 GB
    bytes_scanned_cutoff_per_query = 1073741824

    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.id}/athena-results/"
    }
  }
}
