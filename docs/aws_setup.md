# Hybrid setup: local Airflow writing to AWS S3

> For the fully serverless deployment (Glue + Step Functions + Terraform), see
> **[aws/README.md](../aws/README.md)**. This page covers the simpler hybrid option: Airflow and
> Spark keep running in Docker on your laptop, but the data lake lives in real AWS S3.

The pipeline code does not change; only `.env` does. Spark writes to `s3a://` paths and boto3
talks to AWS instead of writing to the local `data/lake` folder.

## 1. Create an IAM user for the pipeline (never use the root account)

1. AWS Console → **IAM** → **Users** → **Create user** → name it `nyc-taxi-pipeline`.
2. **Attach policies directly** → create an inline policy with the JSON below
   (replace `<your-bucket>`). It only allows access to this one bucket.
3. Open the user → **Security credentials** → **Create access key** → *Application running
   outside AWS*. Copy the key ID and secret.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:CreateBucket", "s3:ListBucket", "s3:GetBucketLocation"],
      "Resource": "arn:aws:s3:::<your-bucket>"
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::<your-bucket>/*"
    }
  ]
}
```

## 2. Point the pipeline at AWS

Edit `.env` (it is git-ignored, so keys never reach GitHub):

```bash
LAKE_ROOT=                            # empty = use S3 instead of the local folder
AWS_ACCESS_KEY_ID=<access key id>
AWS_SECRET_ACCESS_KEY=<secret access key>
AWS_DEFAULT_REGION=us-east-1
S3_ENDPOINT_URL=                      # empty = real AWS S3
LAKE_BUCKET=nyc-taxi-lake-<yourname>  # bucket names are global, make it unique
```

Restart and run:

```bash
docker compose down && docker compose up -d
```

Then trigger the DAG in Airflow. The pipeline creates the bucket on its first run.

## 3. Query the lake with Athena

1. AWS Console → **Athena** → **Settings** → set a query result location, for example
   `s3://<your-bucket>/athena-results/`.
2. Run `sql/athena/create_tables.sql` (replace `<your-bucket>` first).
3. Run the queries in `sql/athena/analysis_queries.sql`.
4. Take screenshots of the S3 folders, the Athena results and the Airflow run for the README.

## 4. Avoid charges

- Stay on the AWS **Free plan**.
- Three months of taxi data is about 150 MB of raw files: tiny for S3 and Athena.
- When you have your screenshots: empty and delete the bucket, then delete the IAM access key.
  The project still runs locally (local folder lake) at any time.
