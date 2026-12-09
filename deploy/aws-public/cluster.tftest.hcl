mock_provider "aws" {
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/strata-public-test" }
  }
  mock_resource "aws_cloudformation_stack" {
    defaults = { outputs = { PublicIp = "192.0.2.1" } }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_ssm_parameter" {
    defaults = { value = "ami-0123456789abcdef0" }
  }
}

mock_provider "time" {
  mock_resource "time_static" {
    defaults = { rfc3339 = "2026-12-09T00:00:00Z" }
  }
}

variables {
  image_tar         = "status.py"
  client_token_file = "status.py"
  gross_hourly_usd  = 0.02
}

run "public_status_only" {
  assert {
    condition = alltrue([
      for id in range(1, 4) :
      jsondecode(aws_cloudformation_stack.cluster.template_body).Resources["Node${id}"].Properties.NetworkInterfaces[0].AssociatePublicIpAddress == (id == 1)
    ])
    error_message = "Only the first node should have a public IPv4 address."
  }

  assert {
    condition = alltrue([
      for rule in jsondecode(aws_cloudformation_stack.cluster.template_body).Resources.Public.Properties.SecurityGroupIngress :
      rule.FromPort == 80 && rule.ToPort == 80
    ])
    error_message = "The public security group must expose only HTTP."
  }

  assert {
    condition     = output.retirement_utc == "2027-02-07T00:00:00Z"
    error_message = "The default retirement date must be 60 days after launch."
  }
}
