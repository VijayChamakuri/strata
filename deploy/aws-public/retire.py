from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os

import boto3


def month_to_date_gross(now):
    billing = boto3.client("ce", region_name="us-east-1")
    query = {
        "TimePeriod": {
            "Start": now.date().replace(day=1).isoformat(),
            "End": (now.date() + timedelta(days=1)).isoformat(),
        },
        "Granularity": "DAILY",
        "Metrics": ["UnblendedCost"],
        "Filter": {"Not": {"Dimensions": {"Key": "RECORD_TYPE", "Values": ["Credit", "Refund"]}}},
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
        spend = month_to_date_gross(datetime.now(timezone.utc))
        if spend < Decimal(os.environ["CAP_USD"]):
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
    if reason == "spend":
        evidence["month_to_date_gross_usd"] = str(spend)
    boto3.client("s3").put_object(
        Bucket=os.environ["ARCHIVE_BUCKET"],
        Key="status/retirement.json",
        Body=json.dumps(evidence).encode(),
        ContentType="application/json",
    )
    return {"retiring": True, "reason": reason}
