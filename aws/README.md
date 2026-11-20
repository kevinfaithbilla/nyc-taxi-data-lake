# AWS deployment: serverless pipeline with Glue, Step Functions and Terraform

The same `pipeline` package that runs locally in Docker/Airflow is deployed to AWS as a fully
serverless pipeline. **Terraform** creates every resource with one command and removes
everything with another.

```mermaid
flowchart LR
    EB["EventBridge<br/>monthly schedule"] -.-> SF
    YOU["run_pipeline.sh<br/>(backfill)"] --> SF
    subgraph SF["Step Functions state machine (Map: one month at a time)"]
        direction LR
        I["Glue: ingest"] --> T["Glue: transform<br/>(PySpark)"] --> Q["Glue: quality gate"] --> C["Glue: curate"] --> P["Glue: publish metrics"]
    end
    TLC["NYC TLC files"] --> I
    SF --> S3[("S3 data lake<br/>raw / processed / curated")]
    S3 --> CAT["Glue Data Catalog<br/>(partition projection)"] --> ATH["Athena SQL"]
```

| Local (dev) | AWS (production) |
|---|---|
| Airflow DAG | Step Functions state machine + EventBridge schedule |
| PySpark in Docker | AWS Glue 5.0 Spark jobs (one per step) |
| `data/lake` folder | Amazon S3 |
| XCom | Step results saved as JSON in S3 |
| Streamlit dashboard | Athena SQL over Glue Data Catalog tables |

## What Terraform creates

- **S3 bucket** (encrypted, public access blocked) for the lake, the deployment artifacts and Athena results
- **5 Glue jobs**: ingest, transform, quality, curate, publish (Glue 5.0, 2 × G.1X workers each)
- **Step Functions state machine** with retries on transient Glue errors and a clear failure state
- **EventBridge rule**: monthly schedule, **disabled by default**
- **Glue Data Catalog** database + 4 tables with partition projection (no crawlers needed)
- **Athena workgroup** with a 1 GB-per-query scan limit
- **IAM roles** with least privilege (Glue → only this bucket, Step Functions → only these jobs)
- Optional **AWS Budgets** alert at $5/month

## Cost

Glue charges per second of DPU time ($0.44 per DPU-hour), and this pipeline uses 2 DPUs per step.
A month of data takes roughly 5–10 minutes of Glue time in total, so **a 3-month backfill
costs well under $1**. The free credits on a new AWS account cover it. S3 storage for this
data is a few cents, and Athena queries here scan only megabytes.

## Deploy (about 20 minutes, from AWS CloudShell, no keys on your laptop)

**Before you start:** push this project to GitHub, and sign in to the AWS Console
(as an IAM user with admin rights, not the root user).

**1. Open CloudShell.** Click the `>_` icon in the top bar of the AWS Console, region
**us-east-1 (N. Virginia)**.

**2. Install Terraform** (one time; CloudShell keeps your home folder):

```bash
curl -sSLO https://releases.hashicorp.com/terraform/1.9.8/terraform_1.9.8_linux_amd64.zip
unzip -o terraform_1.9.8_linux_amd64.zip && mkdir -p ~/bin && mv terraform ~/bin/
terraform version
```

**3. Get the code and configure it:**

```bash
git clone https://github.com/kevinfaithbilla/nyc-taxi-data-lake.git
cd nyc-taxi-data-lake/aws/terraform
cp terraform.tfvars.example terraform.tfvars
nano terraform.tfvars          # set a unique bucket_name (and optionally your email)
```

**4. Create the infrastructure:**

```bash
terraform init
terraform plan                 # review: ~25 resources to add
terraform apply                # type "yes"
```

**5. Run the pipeline** for January–March 2024:

```bash
../scripts/run_pipeline.sh 2024-01 2024-03
```

It prints a link to the execution graph and waits until it finishes (about 15–30 minutes).

**6. Query with Athena.** In the Athena console, choose workgroup **nyc-taxi-workgroup** and
database **nyc_taxi_lake**, then run the queries from
[`../sql/athena/analysis_queries.sql`](../sql/athena/analysis_queries.sql). The tables already
exist, and partitions are found automatically.

**7. Take screenshots for the README:**
- the Step Functions execution graph, all green
- the S3 bucket folders (raw / processed / curated)
- an Athena query with results
- the Glue jobs list with run times

Save them in `docs/images/`.

**8. Tear everything down** (no ongoing cost):

```bash
terraform destroy              # type "yes", which deletes all resources including the bucket
```

You can redeploy anytime with `terraform apply`.

## Troubleshooting

| Problem | Fix |
|---|---|
| `BucketAlreadyExists` | Bucket names are global; pick another `bucket_name` |
| Ingest fails with `SourceNotAvailableError` | The TLC hasn't published that month yet; choose an earlier month |
| Quality gate fails | Open the failed Glue run → **Output logs**; the log lists each check as PASS or FAIL |
| A Glue job fails on start | Glue → Jobs → the job → **Runs** tab → error message and CloudWatch logs |
