"""Interactive Streamlit dashboard for the Automated Image Moderation Pipeline.

Features:
1. Upload JPEG/PNG images to Amazon S3 ('uploads/') and watch live Lambda + Rekognition results.
2. Query processed JSON moderation records using Amazon Athena SQL.
3. Filter by status and confidence score, view charts, and inspect individual images/labels.
"""

import hashlib
import json
import os
import re
import time
import uuid
from pathlib import Path

import boto3
import pandas as pd
import streamlit as st
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from dotenv import load_dotenv

load_dotenv()

MAX_IMAGE_BYTES = 15 * 1024 * 1024
ALLOWED_EXTENSIONS = {".jpg", ".jpeg", ".png"}
ALLOWED_STATUSES = {"ALL", "APPROVED", "FLAGGED", "REJECTED", "ERROR"}
SAFE_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _normalize_prefix(prefix: str) -> str:
    cleaned = prefix.strip().lstrip("/")
    if cleaned and not cleaned.endswith("/"):
        cleaned += "/"
    return cleaned


def get_config() -> dict[str, str]:
    region = os.environ.get("AWS_REGION", "us-east-1").strip() or "us-east-1"
    bucket = os.environ.get("S3_BUCKET_NAME", "").strip()
    upload_prefix = _normalize_prefix(os.environ.get("UPLOAD_PREFIX", "uploads/"))
    results_prefix = _normalize_prefix(os.environ.get("RESULTS_PREFIX", "moderation-results/"))
    athena_db = os.environ.get("ATHENA_DATABASE", "moderation_db").strip() or "moderation_db"
    athena_table = os.environ.get("ATHENA_TABLE", "moderation_results").strip() or "moderation_results"
    athena_output = (
        os.environ.get("ATHENA_OUTPUT_LOCATION", "").strip()
        or (f"s3://{bucket}/athena-query-results/" if bucket else "")
    )
    return {
        "aws_region": region,
        "s3_bucket": bucket,
        "upload_prefix": upload_prefix,
        "results_prefix": results_prefix,
        "athena_database": athena_db,
        "athena_table": athena_table,
        "athena_output_location": athena_output,
    }


def validate_image_file(filename: str, data: bytes) -> tuple[bool, str, str]:
    """Validate image extension, size (<= 15 MB), and JPEG/PNG header bytes."""
    ext = Path(filename).suffix.lower()
    if ext not in ALLOWED_EXTENSIONS:
        return False, f"Unsupported extension '{ext}'. Please upload a .jpg, .jpeg, or .png file.", ""
    if len(data) == 0:
        return False, "Uploaded file is empty.", ""
    if len(data) > MAX_IMAGE_BYTES:
        return False, "Image exceeds the 15 MB Amazon Rekognition S3 limit.", ""
    if ext in {".jpg", ".jpeg"} and data[:3] == b"\xff\xd8\xff":
        return True, "", "image/jpeg"
    if ext == ".png" and data[:8] == b"\x89PNG\r\n\x1a\n":
        return True, "", "image/png"
    return False, "File content does not match a valid JPEG or PNG image.", ""


def run_athena_query(athena_client, query: str, database: str, output_location: str) -> pd.DataFrame:
    """Execute an Athena SQL query, wait for completion, and paginate all rows."""
    response = athena_client.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": database},
        ResultConfiguration={"OutputLocation": output_location},
    )
    execution_id = response["QueryExecutionId"]

    deadline = time.monotonic() + 30
    state = "QUEUED"
    status_detail = {}

    while time.monotonic() < deadline:
        check = athena_client.get_query_execution(QueryExecutionId=execution_id)
        status_detail = check["QueryExecution"]["Status"]
        state = status_detail["State"]
        if state in {"SUCCEEDED", "FAILED", "CANCELLED"}:
            break
        time.sleep(0.5)

    if state != "SUCCEEDED":
        reason = status_detail.get("StateChangeReason", f"Query ended with status {state}")
        raise RuntimeError(reason)

    headers: list[str] = []
    rows: list[list[str]] = []
    next_token = None
    first_page = True

    while True:
        params = {"QueryExecutionId": execution_id, "MaxResults": 1000}
        if next_token:
            params["NextToken"] = next_token

        page = athena_client.get_query_results(**params)
        result_rows = page.get("ResultSet", {}).get("Rows", [])

        if first_page:
            if not result_rows:
                return pd.DataFrame()
            headers = [col.get("VarCharValue", f"col_{i}") for i, col in enumerate(result_rows[0]["Data"])]
            data_rows = result_rows[1:]
            first_page = False
        else:
            data_rows = result_rows

        for row in data_rows:
            values = [col.get("VarCharValue", "") for col in row.get("Data", [])]
            while len(values) < len(headers):
                values.append("")
            rows.append(values[: len(headers)])

        next_token = page.get("NextToken")
        if not next_token:
            break

    return pd.DataFrame(rows, columns=headers)


def load_athena_results(athena_client, cfg: dict[str, str], status_filter: str, min_conf: float) -> pd.DataFrame:
    db = cfg["athena_database"]
    table = cfg["athena_table"]
    if not SAFE_NAME_RE.match(db) or not SAFE_NAME_RE.match(table):
        raise ValueError("Invalid Athena database or table name.")

    conditions = [f"COALESCE(max_confidence, 0.0) >= {float(min_conf):.2f}"]
    if status_filter in ALLOWED_STATUSES and status_filter != "ALL":
        conditions.append(f"status = '{status_filter}'")

    query = f"""
    SELECT
        image_id,
        image_key,
        filename,
        status,
        max_confidence,
        label_count,
        primary_label,
        labels_summary,
        processed_at,
        error_message
    FROM {db}.{table}
    WHERE {" AND ".join(conditions)}
    ORDER BY processed_at DESC
    LIMIT 200
    """.strip()

    df = run_athena_query(athena_client, query, db, cfg["athena_output_location"])
    if not df.empty:
        df["max_confidence"] = pd.to_numeric(df["max_confidence"], errors="coerce").fillna(0.0)
        df["label_count"] = pd.to_numeric(df["label_count"], errors="coerce").fillna(0).astype(int)
    return df


def load_label_counts(athena_client, cfg: dict[str, str]) -> pd.DataFrame:
    db = cfg["athena_database"]
    table = cfg["athena_table"]
    query = f"""
    SELECT lbl.name AS label_name, COUNT(*) AS detections
    FROM {db}.{table}
    CROSS JOIN UNNEST(moderation_labels) AS t(lbl)
    GROUP BY lbl.name
    ORDER BY detections DESC
    LIMIT 10
    """.strip()
    df = run_athena_query(athena_client, query, db, cfg["athena_output_location"])
    if not df.empty:
        df["detections"] = pd.to_numeric(df["detections"], errors="coerce").fillna(0).astype(int)
    return df


def main() -> None:
    st.set_page_config(page_title="AWS Automated Image Moderation", layout="wide")
    st.title("Automated Image Moderation Dashboard")
    st.caption("Amazon S3 + AWS Lambda + Amazon Rekognition + Amazon Athena")

    cfg = get_config()
    if not cfg["s3_bucket"] or "YOUR-" in cfg["s3_bucket"].upper():
        st.error(
            "Environment variable S3_BUCKET_NAME is not set. "
            "Export S3_BUCKET_NAME (or add it to .env) and restart Streamlit."
        )
        st.stop()

    try:
        s3_client = boto3.client("s3", region_name=cfg["aws_region"])
        athena_client = boto3.client("athena", region_name=cfg["aws_region"])
    except NoCredentialsError:
        st.error("No AWS credentials found. Attach an IAM role to EC2 or configure AWS CLI locally.")
        st.stop()

    st.info(
        f"Connected Bucket: `{cfg['s3_bucket']}` | Region: `{cfg['aws_region']}` | "
        f"Athena Table: `{cfg['athena_database']}.{cfg['athena_table']}`"
    )

    # --- Section 1: Upload Image to S3 ---
    st.header("1. Upload Image for Automated Moderation")
    uploaded_file = st.file_uploader("Choose a JPEG or PNG image (max 15 MB)", type=["jpg", "jpeg", "png"])

    if uploaded_file is not None:
        raw_bytes = uploaded_file.getvalue()
        ok, err, content_type = validate_image_file(uploaded_file.name, raw_bytes)
        if not ok:
            st.error(err)
        else:
            st.image(raw_bytes, caption=f"Selected: {uploaded_file.name}", width=280)
            if st.button("Upload to S3 & Analyze", type="primary"):
                safe_name = re.sub(r"[^A-Za-z0-9._-]", "_", Path(uploaded_file.name).name)[:80]
                object_key = f"{cfg['upload_prefix']}{uuid.uuid4().hex[:8]}_{safe_name}"
                image_id = hashlib.sha256(f"{cfg['s3_bucket']}/{object_key}".encode("utf-8")).hexdigest()[:24]

                try:
                    s3_client.put_object(
                        Bucket=cfg["s3_bucket"],
                        Key=object_key,
                        Body=raw_bytes,
                        ContentType=content_type,
                    )
                except (ClientError, BotoCoreError) as exc:
                    st.error(f"S3 upload failed: {exc}")
                else:
                    st.success(f"Uploaded to `s3://{cfg['s3_bucket']}/{object_key}`.")
                    result_key = f"{cfg['results_prefix']}{image_id}.json"

                    record = None
                    with st.spinner("Waiting up to 15 seconds for AWS Lambda + Rekognition..."):
                        for _ in range(15):
                            time.sleep(1)
                            try:
                                obj = s3_client.get_object(Bucket=cfg["s3_bucket"], Key=result_key)
                                record = json.loads(obj["Body"].read().decode("utf-8").splitlines()[0])
                                break
                            except ClientError:
                                continue

                    if record is None:
                        st.warning(
                            "Image uploaded, but no result JSON appeared within 15 seconds. "
                            "Check your Lambda S3 trigger and CloudWatch logs, then click Refresh below."
                        )
                    else:
                        status = record.get("status", "UNKNOWN")
                        if status == "APPROVED":
                            st.success(f"Result: APPROVED (Max confidence: {record.get('max_confidence', 0):.2f}%)")
                        elif status == "FLAGGED":
                            st.warning(f"Result: FLAGGED ({record.get('labels_summary', '')})")
                        elif status == "REJECTED":
                            st.error(f"Result: REJECTED ({record.get('labels_summary', '')})")
                        else:
                            st.error(f"Result: {status} — {record.get('error_message', '')}")

                        if record.get("moderation_labels"):
                            st.dataframe(pd.DataFrame(record["moderation_labels"]), use_container_width=True, hide_index=True)

    st.markdown("---")

    # --- Section 2: Query & Display Results via Amazon Athena ---
    st.header("2. Moderation Analytics (Amazon Athena)")
    col1, col2, col3 = st.columns([1.2, 1.5, 1])
    with col1:
        status_filter = st.selectbox("Status Filter", ["ALL", "APPROVED", "FLAGGED", "REJECTED", "ERROR"])
    with col2:
        min_conf = st.slider("Minimum Confidence (%)", min_value=0, max_value=100, value=0)
    with col3:
        st.write("")
        st.button("Refresh Results from Athena")

    try:
        df = load_athena_results(athena_client, cfg, status_filter, float(min_conf))
    except Exception as exc:
        st.error(f"Athena query failed: {exc}")
        st.info("Make sure you created `moderation_db` and `moderation_results` in the Amazon Athena Console (Milestone 1).")
        return

    if df.empty:
        st.info("No moderation records found yet. Upload an image above to run the pipeline.")
        return

    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Total Images", len(df))
    m2.metric("Approved", int((df["status"] == "APPROVED").sum()))
    m3.metric("Flagged", int((df["status"] == "FLAGGED").sum()))
    m4.metric("Rejected", int((df["status"] == "REJECTED").sum()))

    c1, c2 = st.columns(2)
    with c1:
        st.subheader("Moderation Status Counts")
        st.bar_chart(df["status"].value_counts())
    with c2:
        st.subheader("Top Detected Labels")
        try:
            label_df = load_label_counts(athena_client, cfg)
            if not label_df.empty:
                st.bar_chart(label_df.set_index("label_name")["detections"])
            else:
                st.caption("No unsafe labels detected yet.")
        except Exception as exc:
            st.warning(f"Could not aggregate labels: {exc}")

    st.subheader("Processed Moderation Records")
    st.dataframe(
        df[["processed_at", "filename", "status", "max_confidence", "label_count", "labels_summary", "error_message"]],
        use_container_width=True,
        hide_index=True,
    )

    # --- Section 3: Inspect Individual Image & Labels ---
    st.subheader("Inspect Image & Detailed Confidence Scores")
    choices = {f"{row['filename']} ({row['status']} - {row['max_confidence']:.1f}%) [{row['image_id'][:8]}]": row for _, row in df.iterrows()}
    selected_label = st.selectbox("Select record", list(choices.keys()))
    selected_row = choices[selected_label]

    show_image = True
    if selected_row["status"] in {"FLAGGED", "REJECTED"}:
        show_image = st.checkbox("Reveal flagged/rejected image", value=False)

    if show_image:
        try:
            img_obj = s3_client.get_object(Bucket=cfg["s3_bucket"], Key=selected_row["image_key"])
            st.image(img_obj["Body"].read(), caption=selected_row["image_key"], width=320)
        except ClientError as exc:
            st.warning(f"Could not load image from S3: {exc.response['Error'].get('Code', 'Error')}")

    try:
        json_obj = s3_client.get_object(
            Bucket=cfg["s3_bucket"], Key=f"{cfg['results_prefix']}{selected_row['image_id']}.json"
        )
        detail = json.loads(json_obj["Body"].read().decode("utf-8").splitlines()[0])
        if detail.get("moderation_labels"):
            st.dataframe(pd.DataFrame(detail["moderation_labels"]), use_container_width=True, hide_index=True)
        else:
            st.info("No unsafe moderation labels detected for this image.")
    except ClientError as exc:
        st.warning(f"Could not load full JSON details: {exc.response['Error'].get('Code', 'Error')}")


if __name__ == "__main__":
    main()
