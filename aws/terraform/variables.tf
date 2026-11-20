variable "region" {
  description = "AWS region for every resource"
  type        = string
  default     = "us-east-1"
}

variable "project" {
  description = "Prefix for resource names"
  type        = string
  default     = "nyc-taxi"
}

variable "bucket_name" {
  description = "Globally unique S3 bucket name for the data lake, e.g. nyc-taxi-lake-kevin-2026"
  type        = string
}

variable "tlc_base_url" {
  description = "Where the NYC TLC publishes trip files"
  type        = string
  default     = "https://d37ci6vzurychx.cloudfront.net"
}

variable "min_retention_ratio" {
  description = "Quality gate: minimum share of raw rows that must survive cleaning"
  type        = string
  default     = "0.80"
}

variable "glue_worker_type" {
  description = "Glue worker size (G.1X = 4 vCPU, 16 GB)"
  type        = string
  default     = "G.1X"
}

variable "glue_workers" {
  description = "Workers per Glue job (2 is the minimum and plenty for one month of data)"
  type        = number
  default     = 2
}

variable "enable_monthly_schedule" {
  description = "Run automatically every month via EventBridge. Off by default to avoid surprise runs."
  type        = bool
  default     = false
}

variable "budget_alert_email" {
  description = "Email for a $5/month AWS Budgets alert. Leave empty to skip."
  type        = string
  default     = ""
}
