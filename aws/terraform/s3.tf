# ---- Data lake bucket ----------------------------------------------------------------------
resource "aws_s3_bucket" "lake" {
  bucket = var.bucket_name
  # Lets `terraform destroy` remove the bucket together with its data (portfolio project).
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    id     = "expire-athena-query-results"
    status = "Enabled"
    filter {
      prefix = "athena-results/"
    }
    expiration {
      days = 7
    }
  }
}

# ---- Deployment artifacts: pipeline package + Glue job scripts ----------------------------
data "archive_file" "pipeline" {
  type        = "zip"
  source_dir  = "${path.module}/../../src"
  output_path = "${path.module}/build/pipeline.zip"
}

resource "aws_s3_object" "pipeline_package" {
  bucket = aws_s3_bucket.lake.id
  key    = "_artifacts/pipeline.zip"
  source = data.archive_file.pipeline.output_path
  etag   = data.archive_file.pipeline.output_md5
}

resource "aws_s3_object" "glue_script" {
  for_each = toset(local.steps)

  bucket = aws_s3_bucket.lake.id
  key    = "_artifacts/glue_jobs/${each.key}.py"
  source = "${path.module}/../glue_jobs/${each.key}.py"
  etag   = filemd5("${path.module}/../glue_jobs/${each.key}.py")
}
