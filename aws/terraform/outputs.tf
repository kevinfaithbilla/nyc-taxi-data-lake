output "lake_bucket" {
  value = aws_s3_bucket.lake.id
}

output "state_machine_arn" {
  value = aws_sfn_state_machine.pipeline.arn
}

output "athena_workgroup" {
  value = aws_athena_workgroup.lake.name
}

output "athena_database" {
  value = aws_glue_catalog_database.lake.name
}

output "glue_jobs" {
  value = [for job in aws_glue_job.step : job.name]
}

output "step_functions_console" {
  value = "https://${var.region}.console.aws.amazon.com/states/home?region=${var.region}#/statemachines/view/${aws_sfn_state_machine.pipeline.arn}"
}

output "s3_console" {
  value = "https://s3.console.aws.amazon.com/s3/buckets/${aws_s3_bucket.lake.id}?region=${var.region}"
}

output "run_pipeline_command" {
  description = "Backfill Jan-Mar 2024"
  value       = "../scripts/run_pipeline.sh 2024-01 2024-03"
}
