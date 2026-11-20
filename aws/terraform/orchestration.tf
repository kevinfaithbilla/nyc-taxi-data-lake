# ---- Step Functions: the orchestrator (cloud equivalent of the Airflow DAG) ------------------
resource "aws_sfn_state_machine" "pipeline" {
  name     = "${var.project}-pipeline"
  role_arn = aws_iam_role.sfn.arn

  definition = templatefile("${path.module}/state_machine.asl.json", {
    ingest_job    = aws_glue_job.step["ingest"].name
    transform_job = aws_glue_job.step["transform"].name
    quality_job   = aws_glue_job.step["quality"].name
    curate_job    = aws_glue_job.step["curate"].name
    publish_job   = aws_glue_job.step["publish"].name
  })
}

# ---- EventBridge: monthly schedule (disabled unless enable_monthly_schedule = true) ---------
# Runs on the 20th of each month at 09:00 UTC. "auto" processes the month two months back,
# because the TLC publishes trip data with roughly a two-month delay.
resource "aws_cloudwatch_event_rule" "monthly" {
  name                = "${var.project}-monthly-run"
  description         = "Start the NYC taxi pipeline once a month"
  schedule_expression = "cron(0 9 20 * ? *)"
  state               = var.enable_monthly_schedule ? "ENABLED" : "DISABLED"
}

resource "aws_cloudwatch_event_target" "monthly" {
  rule     = aws_cloudwatch_event_rule.monthly.name
  arn      = aws_sfn_state_machine.pipeline.arn
  role_arn = aws_iam_role.events.arn
  input    = jsonencode({ months = [{ year = "auto", month = "auto" }] })
}
