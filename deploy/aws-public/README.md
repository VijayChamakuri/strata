# Public cluster

Terraform provisions a CloudFormation stack with three ARM64 `t4g.nano` nodes and one public IPv4 address in `us-east-2`. Client, peer and metrics traffic stay on the cluster security group. Public port 80 serves the status page and its JSON. The status process writes a small KV value from inside the VPC and records the time of each successful write. A traffic shaper caps public HTTP egress. Each instance uses standard CPU credits.

The nodes load an ARM64 Docker archive and a shared client token from a private S3 bucket through a gateway endpoint. The CLI writer inherits the token from its node container. Keep the token file outside the repository. The one-time schedule retires the cluster after 60 days. The spend schedule checks the account's month-to-date gross AWS cost daily through Cost Explorer, excluding credits and refunds, and retires the cluster at $40. Both paths delete the CloudFormation stack and write their reason to `status/retirement.json`.

The private artifact bucket keeps the last uploaded `status/index.html` and `status/status.json` available after stack deletion. The bootstrap inputs expire automatically. The bucket and the associated Terraform-managed IAM roles can be removed after archiving. Copy the two status files into GitHub Pages manually to publish the final observation.

```sh
scripts/public-cost.sh
docker build --platform linux/arm64 --target strata -t strata:public .
docker save -o /tmp/strata-public.tar strata:public
export TF_VAR_image_tar=/tmp/strata-public.tar
export TF_VAR_client_token_file=$(mktemp /tmp/strata-public-client.XXXXXXXX)
printf 'STRATA_CLIENT_TOKEN=%s\n' "$(openssl rand -hex 32)" >"$TF_VAR_client_token_file"
export TF_VAR_gross_hourly_usd=$(scripts/public-cost.sh --hourly)
terraform -chdir=deploy/aws-public init
terraform -chdir=deploy/aws-public plan
```

Use distinct Terraform workspaces and names for retirement tests. Set a short `lifetime_minutes` for the deadline test. For the spend test use a longer deadline, a one-minute guard interval and a cap below the account’s current gross bill. For each test verify the cause in `retirement.json`, the stack reaches `DELETE_COMPLETE`, and AWS lists no surviving instances for its project tag. Remove the test workspace's remaining bootstrap resources after collecting the proof.

Local checks exercise the status HTTP routes, both retirement decisions and the rendered stack configuration without contacting AWS.

```sh
terraform -chdir=deploy/aws-public test
python3 -m unittest discover -s deploy/aws-public -p test_public.py
```
