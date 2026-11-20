locals {
  steps = ["ingest", "transform", "quality", "curate", "publish"]
}

# One Glue Spark job per pipeline step. The job scripts are 3-line wrappers; all logic comes
# from the same `pipeline` package that runs locally and in Airflow (shipped as pipeline.zip).
resource "aws_glue_job" "step" {
  for_each = toset(local.steps)

  name              = "${var.project}-${each.key}"
  description       = "NYC taxi pipeline - ${each.key} step"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "5.0" # Spark 3.5, Python 3.11
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_workers
  timeout           = 30 # minutes
  max_retries       = 0  # retries are handled by Step Functions

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${aws_s3_bucket.lake.id}/${aws_s3_object.glue_script[each.key].key}"
  }

  default_arguments = {
    "--extra-py-files"                   = "s3://${aws_s3_bucket.lake.id}/${aws_s3_object.pipeline_package.key}"
    "--additional-python-modules"        = "requests==2.32.3"
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-disable"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    # Pipeline settings (read by pipeline.glue_entry)
    "--PIPELINE_RUNTIME"    = "glue"
    "--LAKE_BUCKET"         = aws_s3_bucket.lake.id
    "--TLC_BASE_URL"        = var.tlc_base_url
    "--MIN_RETENTION_RATIO" = var.min_retention_ratio
    "--AWS_DEFAULT_REGION"  = var.region
    "--year"                = "auto"
    "--month"               = "auto"
  }

  execution_property {
    max_concurrent_runs = 1
  }
}
