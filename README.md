# Cloud-Based Automated Image Moderation Pipeline

A beginner-friendly AWS project that automatically moderates user-uploaded images using **Amazon S3**, **AWS Lambda**, **Amazon Rekognition**, **Amazon Athena**, and a **Streamlit** dashboard hosted on **Amazon EC2**.

## Repository Files

Because the problem statement explicitly requires **AWS Lambda** and an interactive **Streamlit** dashboard, this repository uses `app.py` (Streamlit) and `lambda_function.py` (AWS Lambda handler) instead of a Flask `templates/` directory:

```text
ImageModerationPipeline/
├── app.py                # Single-file Streamlit dashboard (upload, Athena query, inspect)
├── lambda_function.py    # AWS Lambda function (S3 trigger -> Rekognition -> S3 JSON-Lines)
├── requirements.txt      # Python packages for EC2 / local dashboard
├── README.md             # Setup and run instructions
└── .gitignore            # Excludes .env, venv, keys, and caches
```

## Required AWS Services

1. **Amazon S3:** Stores uploaded images (`uploads/`), single-line JSON moderation results (`moderation-results/`), and Athena query outputs (`athena-query-results/`).
2. **AWS Lambda:** Automatically runs `lambda_function.py` when an image is uploaded to `uploads/`.
3. **Amazon Rekognition:** Analyzes each JPEG/PNG image (up to 15 MB) using `DetectModerationLabels`.
4. **Amazon Athena** *(uses AWS Glue Data Catalog)*: Queries the JSON-Lines results stored in S3 using SQL.
5. **Amazon EC2** *(IAM Instance Role)*: Runs the Streamlit dashboard without hardcoded AWS access keys.

## Quick Setup Summary

### 1. Amazon S3 & Athena (`us-east-1`)
- Create a private S3 bucket (for example, `image-moderation-pipeline-<ACCOUNT_ID>-us-east-1`) with folders `uploads/`, `moderation-results/`, and `athena-query-results/`.
- In the **Amazon Athena** query editor, set the query result location to `s3://<YOUR-BUCKET>/athena-query-results/` and run:

```sql
CREATE DATABASE IF NOT EXISTS moderation_db;
```

Then run (replacing `YOUR-MODERATION-BUCKET-NAME`):

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS moderation_db.moderation_results (
    image_id string,
    source_bucket string,
    image_key string,
    filename string,
    file_size_bytes bigint,
    status string,
    max_confidence double,
    label_count int,
    primary_label string,
    labels_summary string,
    moderation_labels array<struct<name:string, parent_name:string, confidence:double>>,
    processed_at string,
    error_message string
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
WITH SERDEPROPERTIES ('serialization.format' = '1', 'ignore.malformed.json' = 'true')
LOCATION 's3://YOUR-MODERATION-BUCKET-NAME/moderation-results/';
```

### 2. AWS Lambda (`image-moderation-processor`)
- Create IAM role `ImageModerationLambdaRole` with permissions for CloudWatch Logs, `s3:GetObject` on `uploads/*`, `s3:PutObject` on `moderation-results/*`, and `rekognition:DetectModerationLabels`.
- Create Lambda function `image-moderation-processor` (**Python 3.12**), paste `lambda_function.py`, set Timeout to **30 seconds**, and add an **S3 trigger** on `s3:ObjectCreated:*` with Prefix `uploads/`.

### 3. Run Streamlit Dashboard on Amazon EC2
Launch an **Amazon Linux 2023** `t3.micro` instance with an EC2 IAM role (`ImageModerationEC2Role`) and ports `22` and `8501` restricted to **My IP**, then run:

```bash
sudo dnf update -y
sudo dnf install -y git python3 python3-pip
git clone https://github.com/<YOUR-USERNAME>/ImageModerationPipeline.git
cd ImageModerationPipeline
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

export AWS_REGION=us-east-1
export S3_BUCKET_NAME=<YOUR-MODERATION-BUCKET-NAME>
export ATHENA_DATABASE=moderation_db
export ATHENA_TABLE=moderation_results
export ATHENA_OUTPUT_LOCATION=s3://<YOUR-MODERATION-BUCKET-NAME>/athena-query-results/

streamlit run app.py --server.port 8501 --server.address 0.0.0.0 --server.headless true
```

Open `http://<EC2-PUBLIC-IP>:8501` in your browser (lab HTTP testing only; real production deployments require HTTPS). Press `Ctrl+C` in the terminal to stop Streamlit.
