#!/usr/bin/env bash
set -euo pipefail

PROFILE="${AWS_PROFILE:-conductor}"
REGION="${AWS_REGION:-us-east-2}"
LOCATION="US East (Ohio)"
INSTANCE_TYPE="${STRATA_M7_INSTANCE_TYPE:-i4i.xlarge}"
INSTANCES=4
VCPUS_PER_INSTANCE=4
ROOT_GB=20
LOW_HOURS="${STRATA_M7_LOW_HOURS:-1.0}"
HIGH_HOURS="${STRATA_M7_HIGH_HOURS:-2.0}"
LOW_TRANSFER_GB="0.5"
HIGH_TRANSFER_GB="2.0"
MODE="${1:-report}"

INSTANCE_JSON=$(aws pricing get-products \
  --service-code AmazonEC2 \
  --region us-east-1 \
  --profile "$PROFILE" \
  --filters \
    "Type=TERM_MATCH,Field=instanceType,Value=${INSTANCE_TYPE}" \
    "Type=TERM_MATCH,Field=location,Value=${LOCATION}" \
    "Type=TERM_MATCH,Field=operatingSystem,Value=Linux" \
    "Type=TERM_MATCH,Field=tenancy,Value=Shared" \
    "Type=TERM_MATCH,Field=capacitystatus,Value=Used" \
    "Type=TERM_MATCH,Field=preInstalledSw,Value=NA" \
  --max-results 5)

GP3_JSON=$(aws pricing get-products \
  --service-code AmazonEC2 \
  --region us-east-1 \
  --profile "$PROFILE" \
  --filters \
    "Type=TERM_MATCH,Field=productFamily,Value=Storage" \
    "Type=TERM_MATCH,Field=volumeApiName,Value=gp3" \
    "Type=TERM_MATCH,Field=usagetype,Value=USE2-EBS:VolumeUsage.gp3" \
    "Type=TERM_MATCH,Field=location,Value=${LOCATION}" \
  --max-results 5)

XFER_JSON=$(aws pricing get-products \
  --service-code AWSDataTransfer \
  --region us-east-1 \
  --profile "$PROFILE" \
  --filters \
    "Type=TERM_MATCH,Field=fromLocation,Value=${LOCATION}" \
    "Type=TERM_MATCH,Field=transferType,Value=AWS Outbound" \
  --max-results 5)

QUOTA_JSON=$(aws service-quotas get-service-quota \
  --service-code ec2 \
  --quota-code L-1216C47A \
  --region "$REGION" \
  --profile "$PROFILE")

INSTANCE_JSON="$INSTANCE_JSON" \
GP3_JSON="$GP3_JSON" \
XFER_JSON="$XFER_JSON" \
QUOTA_JSON="$QUOTA_JSON" \
python3 - "$MODE" "$REGION" "$LOCATION" "$INSTANCE_TYPE" "$INSTANCES" "$VCPUS_PER_INSTANCE" "$ROOT_GB" "$LOW_HOURS" "$HIGH_HOURS" "$LOW_TRANSFER_GB" "$HIGH_TRANSFER_GB" <<'PY'
import json
import os
import sys
from decimal import Decimal

mode, region, location, itype, instances_s, vcpus_s, root_gb_s, low_h_s, high_h_s, low_gb_s, high_gb_s = sys.argv[1:]
instances = int(instances_s)
vcpus_needed = instances * int(vcpus_s)
root_gb = int(root_gb_s)
total_root_gb = instances * root_gb
low_h = Decimal(low_h_s)
high_h = Decimal(high_h_s)
low_gb = Decimal(low_gb_s)
high_gb = Decimal(high_gb_s)

def first_ondemand_price(raw_json, begin_range=None):
    data = json.loads(raw_json)
    for item_str in data.get("PriceList", []):
        item = json.loads(item_str)
        ondemand = item.get("terms", {}).get("OnDemand", {})
        for term in ondemand.values():
            for dim in term.get("priceDimensions", {}).values():
                if begin_range is not None and dim.get("beginRange") != begin_range:
                    continue
                usd = dim.get("pricePerUnit", {}).get("USD")
                if usd is not None:
                    return Decimal(usd), dim.get("unit", ""), dim.get("description", "")
    raise SystemExit("failed to extract on-demand USD price from AWS Pricing API response")

ec2_hr, ec2_unit, ec2_desc = first_ondemand_price(os.environ["INSTANCE_JSON"])
gp3_gb_mo, gp3_unit, gp3_desc = first_ondemand_price(os.environ["GP3_JSON"])
xfer_gb, xfer_unit, xfer_desc = first_ondemand_price(os.environ["XFER_JSON"], begin_range="0")
quota = json.loads(os.environ["QUOTA_JSON"])["Quota"]
quota_vcpus = Decimal(str(quota["Value"]))

hours_per_month = Decimal("730")
compute_hr = ec2_hr * instances
disk_hr = (gp3_gb_mo * total_root_gb) / hours_per_month
hourly_burn = compute_hr + disk_hr

if mode == "--hourly":
    print(f"{hourly_burn:.6f}")
    sys.exit(0)

compute_low = compute_hr * low_h
compute_high = compute_hr * high_h
disk_low = disk_hr * low_h
disk_high = disk_hr * high_h
xfer_low = xfer_gb * low_gb
xfer_high = xfer_gb * high_gb
total_low = compute_low + disk_low + xfer_low
total_high = compute_high + disk_high + xfer_high

quota_status = "OK" if quota_vcpus >= vcpus_needed else "INSUFFICIENT"

print(f"Strata M7 AWS cost estimate ({region} / {location}, profile={os.environ.get('AWS_PROFILE', 'conductor')})")
print(f"Quota L-1216C47A (On-Demand Standard vCPUs): {quota_vcpus:.0f} available vs {vcpus_needed} needed ({quota_status})")
print()
print("Unit prices from AWS Pricing API (live):")
print(f"  EC2 {itype} Linux On-Demand : ${ec2_hr:.4f} / {ec2_unit}  ({ec2_desc})")
print(f"  EBS gp3 single-AZ storage    : ${gp3_gb_mo:.4f} / {gp3_unit}  ({gp3_desc})")
print(f"  Local NVMe (1 x 937 GB)      : $0.0000 / Hr  (included with {itype})")
print(f"  Outbound data transfer       : ${xfer_gb:.4f} / {xfer_unit}  ({xfer_desc})")
print()
print("Line-by-line arithmetic:")
print(f"  Compute hourly   : {instances} instances x ${ec2_hr:.4f}/hr = ${compute_hr:.4f}/hr")
print(f"  Compute (low)    : ${compute_hr:.4f}/hr x {low_h:.2f} hr = ${compute_low:.4f}")
print(f"  Compute (high)   : ${compute_hr:.4f}/hr x {high_h:.2f} hr = ${compute_high:.4f}")
print(f"  Disk hourly      : {instances} x {root_gb} GB = {total_root_gb} GB x ${gp3_gb_mo:.4f}/GB-mo / 730 hr = ${disk_hr:.6f}/hr")
print(f"  Disk (low)       : ${disk_hr:.6f}/hr x {low_h:.2f} hr = ${disk_low:.4f}")
print(f"  Disk (high)      : ${disk_hr:.6f}/hr x {high_h:.2f} hr = ${disk_high:.4f}")
print(f"  Transfer (low)   : {low_gb:.2f} GB x ${xfer_gb:.4f}/GB = ${xfer_low:.4f}")
print(f"  Transfer (high)  : {high_gb:.2f} GB x ${xfer_gb:.4f}/GB = ${xfer_high:.4f}")
print(f"  Combined burn    : ${hourly_burn:.4f}/hr (compute + disk)")
print()
print(f"Low total  ({low_h:.2f} hr, {low_gb:.2f} GB out) : ${total_low:.2f}")
print(f"High total ({high_h:.2f} hr, {high_gb:.2f} GB out) : ${total_high:.2f}")
PY
