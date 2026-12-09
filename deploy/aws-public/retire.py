from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os

import boto3


def cost_since(start, now, project):
    billing = boto3.client("ce", region_name="us-east-1")
    query = {
        "TimePeriod": {
            "Start": start.date().isoformat(),
            "End": (now.date() + timedelta(days=1)).isoformat(),
        },
        "Granularity": "DAILY",
        "Metrics": ["UnblendedCost"],
        "Filter": {"And": [
            {"Tags": {"Key": "project", "Values": [project]}},
            {"Not": {"Dimensions": {"Key": "RECORD_TYPE", "Values": ["Credit", "Refund"]}}},
        ]},
    }
    total = Decimal(0)
    while True:
        page = billing.get_cost_and_usage(**query)
        total += sum(Decimal(day["Total"]["UnblendedCost"]["Amount"])
                     for day in page["ResultsByTime"])
        token = page.get("NextPageToken")
        if not token:
            return total
        query["NextPageToken"] = token


def handler(event, _context):
    reason = event["reason"]
    if reason == "spend":
        now = datetime.now(timezone.utc)
        start = datetime.fromisoformat(os.environ["LAUNCHED_AT"].replace("Z", "+00:00"))
        hourly = Decimal(os.environ["GROSS_HOURLY_USD"])
        elapsed = Decimal(str((now - start).total_seconds()))
        estimate = hourly * elapsed / 3600
        cap = Decimal(os.environ["CAP_USD"])
        if estimate < cap and cost_since(start, now, os.environ["PROJECT"]) < cap:
            return {"retiring": False}
    elif reason != "deadline":
        raise ValueError("unknown retirement trigger")

    stack = os.environ["STACK_ID"]
    boto3.client("cloudformation").delete_stack(StackName=stack)
    evidence = {
        "stack": stack,
        "reason": reason,
        "requested_at": datetime.now(timezone.utc).isoformat(),
    }
    boto3.client("s3").put_object(
        Bucket=os.environ["ARCHIVE_BUCKET"],
        Key="status/retirement.json",
        Body=json.dumps(evidence).encode(),
        ContentType="application/json",
    )
    return {"retiring": True, "reason": reason}
