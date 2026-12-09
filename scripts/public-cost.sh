#!/usr/bin/env bash
set -euo pipefail

python3 - "${AWS_PROFILE:-conductor}" "${1:-report}" <<'PY'
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import json
import subprocess
import sys

profile, mode = sys.argv[1:]
if mode not in {"report", "--hourly"}:
    raise SystemExit("usage: scripts/public-cost.sh [--hourly]")


def price(service, usage, **attrs):
    filters = {"usagetype": usage, **attrs}
    if "fromRegionCode" not in filters:
        filters["regionCode"] = "us-east-2"
    command = [
        "aws", "pricing", "get-products", "--profile", profile, "--region", "us-east-1",
        "--service-code", service, "--output", "json", "--no-cli-pager", "--filters",
        *(f"Type=TERM_MATCH,Field={key},Value={val}" for key, val in filters.items()),
    ]
    products = json.loads(subprocess.check_output(command, text=True))["PriceList"]
    rates = {
        Decimal(dim["pricePerUnit"]["USD"])
        for product in products
        for term in json.loads(product)["terms"]["OnDemand"].values()
        for dim in term["priceDimensions"].values()
    }
    if not rates or max(rates) <= 0:
        raise SystemExit(f"AWS Pricing API returned no positive rate for {service} {usage}")
    return max(rates)


with ThreadPoolExecutor() as workers:
    compute = workers.submit(price, "AmazonEC2", "USE2-BoxUsage:t4g.nano",
                             operatingSystem="Linux", tenancy="Shared", capacitystatus="Used",
                             preInstalledSw="NA")
    ebs = workers.submit(price, "AmazonEC2", "USE2-EBS:VolumeUsage.gp3", volumeApiName="gp3")
    ipv4 = workers.submit(price, "AmazonVPC", "USE2-PublicIPv4:InUseAddress")
    scheduler = workers.submit(price, "AWSEvents", "USE2-ScheduledInvocation")
    lambda_request = workers.submit(price, "AWSLambda", "USE2-Request")
    lambda_duration = workers.submit(price, "AWSLambda", "USE2-Lambda-GB-Second")
    storage = workers.submit(price, "AmazonS3", "USE2-TimedStorage-ByteHrs")
    put = workers.submit(price, "AmazonS3", "USE2-Requests-Tier1")
    egress = workers.submit(price, "AWSDataTransfer", "USE2-DataTransfer-Out-Bytes",
                            fromRegionCode="us-east-2", transferType="AWS Outbound")
    logs = workers.submit(price, "AmazonCloudWatch", "USE2-DataProcessing-Bytes")

ce = Decimal("0.01")
rows = [
    ("EC2 (3 t4g.nano, standard CPU credits)", compute.result(), "instance-hour",
     3 * 744, 3 * 1440),
    ("EBS (3 x 8 GB gp3)", ebs.result(), "GB-month", 24 * Decimal(744) / 730,
     24 * Decimal(1440) / 730),
    ("Public IPv4 (1)", ipv4.result(), "address-hour", 744, 1440),
    ("EventBridge Scheduler", scheduler.result(), "invocation", 36, 70),
    ("Lambda requests", lambda_request.result(), "invocation", 36, 70),
    ("Lambda duration (128 MiB, 30 s maximum)", lambda_duration.result(), "GB-second",
     36 * Decimal("0.125") * 30, 70 * Decimal("0.125") * 30),
    ("S3 artifact storage", storage.result(), "GB-month", Decimal("0.2"), Decimal("0.4")),
    ("S3 writes", put.result(), "request", 1500, 3000),
    ("Internet egress", egress.result(), "GB", 2, 4),
    ("CloudWatch Logs ingestion", logs.result(), "GB", Decimal("0.01"), Decimal("0.02")),
    ("Cost Explorer API", ce, "request", 31, 60),
]
month = sum(rate * n for _, rate, _, n, _ in rows)
lifetime = sum(rate * n for _, rate, _, _, n in rows)
test_allowance = (month - ce * 31) / 744 + ce * 60

if mode == "report":
    print(f"Strata public cluster gross estimate (us-east-2, profile={profile})")
    print("Unit prices from the AWS Pricing API, except Cost Explorer's published API price.")
    print(f"{'Resource':43} {'USD per unit':27} {'31-day month':>13} {'60 days':>9}")
    for name, rate, unit, monthly, total in rows:
        print(f"{name:43} ${rate:f}/{unit:15} ${rate * monthly:>11.4f} ${rate * total:>8.4f}")
    print(f"Projected gross for a 31-day month: ${month:.2f}")
    print(f"Projected gross for 60 days: ${lifetime:.2f}")
    print(f"Teardown test allowance (two 30-minute windows): ${test_allowance:.2f}")
    print(f"60 days plus teardown test allowance: ${lifetime + test_allowance:.2f}")
    print("The account's $20 monthly spend limit counts gross charges before credits.")
    print("The projected gross must stay below $20 per month and below $40 for 60 days.")

if month + test_allowance >= 20 or lifetime + test_allowance >= 40:
    raise SystemExit("projection exceeds the deployment limit")
if mode == "--hourly":
    print(f"{max(month / 744, lifetime / 1440):.9f}")
PY
