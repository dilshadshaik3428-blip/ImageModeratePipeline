"""AWS Lambda handler for Automated Image Moderation Pipeline.

Triggered automatically by Amazon S3 ObjectCreated events on the 'uploads/' prefix.
Analyzes uploaded JPEG/PNG images with Amazon Rekognition DetectModerationLabels
and writes single-line JSON results to 'moderation-results/' for Amazon Athena.
"""

import hashlib
import json
import logging
import os
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3_client = boto3.client("s3")
rekognition_client = boto3.client("rekognition")

ALLOWED_EXTENSIONS = {".jpg", ".jpeg", ".png"}
MAX_IMAGE_BYTES = 15 * 1024 * 1024  # 15 MB Amazon Rekognition S3 limit


def _normalize_prefix(prefix: str) -> str:
    cleaned = prefix.strip().lstrip("/")
    if cleaned and not cleaned.endswith("/"):
        cleaned += "/"
    return cleaned


def _classify_labels(labels: list[dict], flag_threshold: float, reject_threshold: float) -> tuple[str, float, str]:
    """Return (status, max_confidence, primary_label) from Rekognition moderation labels."""
    if not labels:
        return "APPROVED", 0.0, ""

    sorted_labels = sorted(labels, key=lambda item: float(item.get("Confidence", 0.0)), reverse=True)
    top_label = sorted_labels[0]
    max_conf = round(float(top_label.get("Confidence", 0.0)), 2)
    primary_label = str(top_label.get("Name", ""))

    if max_conf >= reject_threshold:
        return "REJECTED", max_conf, primary_label
    if max_conf >= flag_threshold:
        return "FLAGGED", max_conf, primary_label
    return "APPROVED", max_conf, primary_label


def _write_json_line(bucket: str, results_prefix: str, record: dict) -> str:
    """Write a single-line JSON file required by Athena OpenX JSON SerDe."""
    result_key = f"{results_prefix}{record['image_id']}.json"
    body = json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n"
    s3_client.put_object(
        Bucket=bucket,
        Key=result_key,
        Body=body.encode("utf-8"),
        ContentType="application/x-ndjson",
    )
    return result_key


def lambda_handler(event: dict, context) -> dict:
    """Process S3 ObjectCreated events and store Rekognition moderation results."""
    upload_prefix = _normalize_prefix(os.environ.get("UPLOAD_PREFIX", "uploads/"))
    results_prefix = _normalize_prefix(os.environ.get("RESULTS_PREFIX", "moderation-results/"))
    min_confidence = float(os.environ.get("MIN_CONFIDENCE", "50"))
    flag_threshold = float(os.environ.get("FLAG_THRESHOLD", "60"))
    reject_threshold = float(os.environ.get("REJECT_THRESHOLD", "85"))

    processed = []

    for record in event.get("Records", []):
        if "s3" not in record:
            continue

        bucket = record["s3"]["bucket"]["name"]
        key = urllib.parse.unquote_plus(record["s3"]["object"]["key"], encoding="utf-8")

        # Loop prevention: process only files inside the uploads/ prefix
        if not key.startswith(upload_prefix) or key.endswith("/"):
            logger.info("Skipping non-upload key: %s", key)
            continue

        image_id = hashlib.sha256(f"{bucket}/{key}".encode("utf-8")).hexdigest()[:24]
        filename = Path(key).name
        extension = Path(key).suffix.lower()
        file_size = int(record["s3"]["object"].get("size", 0) or 0)

        output_record = {
            "image_id": image_id,
            "source_bucket": bucket,
            "image_key": key,
            "filename": filename,
            "file_size_bytes": file_size,
            "status": "ERROR",
            "max_confidence": 0.0,
            "label_count": 0,
            "primary_label": "",
            "labels_summary": "",
            "moderation_labels": [],
            "processed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "error_message": "",
        }

        if extension not in ALLOWED_EXTENSIONS:
            output_record["error_message"] = f"Unsupported file type '{extension}'. Use .jpg, .jpeg, or .png."
            _write_json_line(bucket, results_prefix, output_record)
            continue

        if file_size <= 0 or file_size > MAX_IMAGE_BYTES:
            output_record["error_message"] = f"Invalid file size ({file_size} bytes). Limit is 15 MB."
            _write_json_line(bucket, results_prefix, output_record)
            continue

        try:
            response = rekognition_client.detect_moderation_labels(
                Image={"S3Object": {"Bucket": bucket, "Name": key}},
                MinConfidence=min_confidence,
            )
        except ClientError as exc:
            error_code = exc.response.get("Error", {}).get("Code", "Unknown")
            logger.error("Rekognition error for %s: %s", key, error_code)
            if error_code in {"InvalidImageFormatException", "ImageTooLargeException", "InvalidParameterException"}:
                output_record["error_message"] = f"Rekognition rejected image: {error_code}"
                _write_json_line(bucket, results_prefix, output_record)
                continue
            raise

        raw_labels = response.get("ModerationLabels", [])
        formatted_labels = sorted(
            [
                {
                    "name": str(lbl.get("Name", "")),
                    "parent_name": str(lbl.get("ParentName", "")),
                    "confidence": round(float(lbl.get("Confidence", 0.0)), 2),
                }
                for lbl in raw_labels
            ],
            key=lambda item: item["confidence"],
            reverse=True,
        )

        status, max_conf, primary_label = _classify_labels(
            raw_labels, flag_threshold=flag_threshold, reject_threshold=reject_threshold
        )
        summary = ", ".join(f"{item['name']} ({item['confidence']:.1f}%)" for item in formatted_labels[:5])

        output_record.update(
            {
                "status": status,
                "max_confidence": max_conf,
                "label_count": len(formatted_labels),
                "primary_label": primary_label,
                "labels_summary": summary,
                "moderation_labels": formatted_labels,
            }
        )

        result_key = _write_json_line(bucket, results_prefix, output_record)
        logger.info("Processed %s -> %s (max_confidence=%.2f)", key, status, max_conf)
        processed.append({"image_id": image_id, "status": status, "result_key": result_key})

    return {"statusCode": 200, "processed": len(processed), "results": processed}
