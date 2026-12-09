locals {
  trust = { for service in ["ec2", "lambda", "scheduler"] : service => jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "${service}.amazonaws.com" }
    }]
  }) }
}

resource "aws_iam_role" "node" {
  for_each           = toset(["reader", "writer"])
  name               = "${local.project}-${each.key}"
  assume_role_policy = local.trust.ec2
}

resource "aws_iam_role_policy" "node" {
  for_each = aws_iam_role.node
  role     = each.value.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([{
      Effect   = "Allow"
      Action   = "s3:GetObject"
      Resource = "${aws_s3_bucket.artifacts.arn}/bootstrap/*"
      }], each.key == "writer" ? [{
      Effect   = "Allow"
      Action   = "s3:PutObject"
      Resource = [for name in ["index.html", "status.json"] : "${aws_s3_bucket.artifacts.arn}/status/${name}"]
    }] : [])
  })
}

resource "aws_iam_instance_profile" "node" {
  for_each = aws_iam_role.node
  name     = each.value.name
  role     = each.value.name
}

resource "aws_iam_role" "scheduler" {
  name               = "${local.project}-scheduler"
  assume_role_policy = local.trust.scheduler
}

resource "aws_iam_role_policy" "scheduler" {
  role = aws_iam_role.scheduler.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "lambda:InvokeFunction"
      Resource = local.function
    }]
  })
}

resource "aws_iam_role" "retire" {
  name               = "${local.project}-retire"
  assume_role_policy = local.trust.lambda
}

resource "aws_iam_role_policy" "retire" {
  role = aws_iam_role.retire.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["cloudformation:DeleteStack", "cloudformation:DescribeStacks"]
        Resource = "${local.arn}:cloudformation:us-east-2:${local.account}:stack/${local.project}/*"
      },
      {
        Effect   = "Allow"
        Action   = "s3:PutObject"
        Resource = "${aws_s3_bucket.artifacts.arn}/status/retirement.json"
      },
      {
        Effect   = "Allow"
        Action   = "ce:GetCostAndUsage"
        Resource = "*"
      },
      {
        Effect = "Allow"
        Action = [
          "ec2:DescribeInstances", "ec2:DescribeInternetGateways", "ec2:DescribeNetworkInterfaces",
          "ec2:DescribeRouteTables", "ec2:DescribeSecurityGroups", "ec2:DescribeSubnets",
          "ec2:DescribeVpcs", "ec2:DescribeVpcEndpoints", "ec2:DescribeVolumes",
        ]
        Resource = "*"
      },
      {
        Effect = "Allow"
        Action = [
          "ec2:DeleteInternetGateway", "ec2:DeleteRoute", "ec2:DeleteRouteTable",
          "ec2:DeleteSecurityGroup", "ec2:DeleteSubnet", "ec2:DeleteVpc", "ec2:DeleteVpcEndpoints",
          "ec2:DetachInternetGateway", "ec2:DisassociateRouteTable", "ec2:RevokeSecurityGroupIngress",
          "ec2:TerminateInstances",
        ]
        Resource  = "${local.arn}:ec2:us-east-2:${local.account}:*/*"
        Condition = { StringEquals = { "ec2:ResourceTag/project" = local.project } }
      },
      {
        Effect   = "Allow"
        Action   = ["scheduler:GetSchedule", "scheduler:DeleteSchedule"]
        Resource = "${local.arn}:scheduler:us-east-2:${local.account}:schedule/default/${local.project}-*"
      },
      {
        Effect   = "Allow"
        Action   = ["lambda:GetFunction", "lambda:GetFunctionConfiguration", "lambda:DeleteFunction"]
        Resource = local.function
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents", "logs:DeleteLogGroup"]
        Resource = "${local.arn}:logs:us-east-2:${local.account}:log-group:/aws/lambda/${local.project}-retire:*"
      },
      {
        Effect   = "Allow"
        Action   = "logs:DescribeLogGroups"
        Resource = "*"
      },
    ]
  })
}
