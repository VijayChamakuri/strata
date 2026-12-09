locals {
  project    = "strata-public-${var.name}"
  arn        = "arn:aws"
  account    = data.aws_caller_identity.current.account_id
  function   = "${local.arn}:lambda:us-east-2:${local.account}:function:${local.project}-retire"
  network    = "10.89.0.0/24"
  addresses  = [for id in range(1, 4) : cidrhost(local.network, 10 + id)]
  peers      = join(",", [for i, ip in local.addresses : "${i + 1}=${ip}:7111"])
  retirement = timeadd(time_static.launch.rfc3339, "${var.lifetime_minutes}m")
  tags       = [{ Key = "project", Value = local.project }]
  schedules = {
    Deadline = { reason = "deadline", expression = "at(${trimsuffix(local.retirement, "Z")})" }
    Spend    = { reason = "spend", expression = var.guard_minutes == 1 ? "rate(1 minute)" : "rate(${var.guard_minutes} minutes)" }
  }
  ingress = {
    Client  = 7101
    Peer    = 7111
    Metrics = 9201
  }
}

resource "aws_cloudformation_stack" "cluster" {
  name       = local.project
  on_failure = "DELETE"

  depends_on = [
    aws_s3_object.image, aws_s3_object.status,
    aws_iam_role_policy.node, aws_iam_role_policy.scheduler, aws_iam_role_policy.retire,
  ]

  template_body = jsonencode({
    Resources = merge({
      Vpc = {
        Type = "AWS::EC2::VPC"
        Properties = {
          CidrBlock          = "10.89.0.0/16"
          EnableDnsHostnames = true
          EnableDnsSupport   = true
          Tags               = local.tags
        }
      }
      Subnet = {
        Type = "AWS::EC2::Subnet"
        Properties = {
          CidrBlock           = local.network
          VpcId               = { Ref = "Vpc" }
          MapPublicIpOnLaunch = false
          Tags                = local.tags
        }
      }
      Gateway = {
        Type       = "AWS::EC2::InternetGateway"
        Properties = { Tags = local.tags }
      }
      GatewayAttachment = {
        Type = "AWS::EC2::VPCGatewayAttachment"
        Properties = {
          InternetGatewayId = { Ref = "Gateway" }
          VpcId             = { Ref = "Vpc" }
        }
      }
      Routes = {
        Type       = "AWS::EC2::RouteTable"
        Properties = { VpcId = { Ref = "Vpc" }, Tags = local.tags }
      }
      Internet = {
        Type      = "AWS::EC2::Route"
        DependsOn = "GatewayAttachment"
        Properties = {
          DestinationCidrBlock = "0.0.0.0/0"
          GatewayId            = { Ref = "Gateway" }
          RouteTableId         = { Ref = "Routes" }
        }
      }
      RouteAssociation = {
        Type       = "AWS::EC2::SubnetRouteTableAssociation"
        Properties = { RouteTableId = { Ref = "Routes" }, SubnetId = { Ref = "Subnet" } }
      }
      Packages = {
        Type = "AWS::EC2::VPCEndpoint"
        Properties = {
          VpcId           = { Ref = "Vpc" }
          VpcEndpointType = "Gateway"
          ServiceName     = "com.amazonaws.us-east-2.s3"
          RouteTableIds   = [{ Ref = "Routes" }]
          Tags            = local.tags
        }
      }
      Private = {
        Type = "AWS::EC2::SecurityGroup"
        Properties = {
          GroupDescription = "Strata private node traffic"
          VpcId            = { Ref = "Vpc" }
          Tags             = local.tags
        }
      }
      Public = {
        Type = "AWS::EC2::SecurityGroup"
        Properties = {
          GroupDescription = "Strata read-only HTTP status"
          VpcId            = { Ref = "Vpc" }
          SecurityGroupIngress = [{
            IpProtocol = "tcp", FromPort = 80, ToPort = 80, CidrIp = "0.0.0.0/0"
          }]
          Tags = local.tags
        }
      }
      RetirementLogs = {
        Type = "AWS::Logs::LogGroup"
        Properties = {
          LogGroupName    = "/aws/lambda/${local.project}-retire"
          RetentionInDays = 7
          Tags            = local.tags
        }
      }
      Retire = {
        Type      = "AWS::Lambda::Function"
        DependsOn = "RetirementLogs"
        Properties = {
          FunctionName = "${local.project}-retire"
          Runtime      = "python3.12"
          Handler      = "index.handler"
          Role         = aws_iam_role.retire.arn
          Code         = { ZipFile = file("${path.module}/retire.py") }
          MemorySize   = 128
          Timeout      = 30
          Environment = { Variables = {
            STACK_ID         = { Ref = "AWS::StackId" }
            ARCHIVE_BUCKET   = aws_s3_bucket.artifacts.bucket
            PROJECT          = local.project
            CAP_USD          = tostring(var.cap_usd)
            LAUNCHED_AT      = time_static.launch.rfc3339
            GROSS_HOURLY_USD = tostring(var.gross_hourly_usd)
          } }
          Tags = local.tags
        }
      }
      }, { for name, port in local.ingress : "Allow${name}" => {
        Type = "AWS::EC2::SecurityGroupIngress"
        Properties = {
          GroupId               = { Ref = "Private" }
          SourceSecurityGroupId = { Ref = "Private" }
          IpProtocol            = "tcp"
          FromPort              = port
          ToPort                = port
        }
      }
      }, { for name, schedule in local.schedules : name => {
        Type      = "AWS::Scheduler::Schedule"
        DependsOn = ["Node1", "Node2", "Node3"]
        Properties = {
          Name                       = "${local.project}-${lower(name)}"
          ScheduleExpression         = schedule.expression
          ScheduleExpressionTimezone = "UTC"
          FlexibleTimeWindow         = { Mode = "OFF" }
          Target = {
            Arn     = { "Fn::GetAtt" = ["Retire", "Arn"] }
            RoleArn = aws_iam_role.scheduler.arn
            Input   = jsonencode({ reason = schedule.reason })
            RetryPolicy = {
              MaximumEventAgeInSeconds = 3600
              MaximumRetryAttempts     = 4
            }
          }
        }
      }
      }, { for i, ip in local.addresses : "Node${i + 1}" => {
        Type      = "AWS::EC2::Instance"
        DependsOn = ["Packages", "RouteAssociation", "Internet"]
        Properties = {
          ImageId                         = data.aws_ssm_parameter.ami.value
          InstanceType                    = "t4g.nano"
          CreditSpecification             = { CPUCredits = "standard" }
          MetadataOptions                 = { HttpTokens = "required" }
          IamInstanceProfile              = aws_iam_instance_profile.node[i == 0 ? "writer" : "reader"].name
          PropagateTagsToVolumeOnCreation = true
          BlockDeviceMappings = [{
            DeviceName = "/dev/xvda"
            Ebs = {
              VolumeType          = "gp3"
              VolumeSize          = 8
              Encrypted           = true
              DeleteOnTermination = true
            }
          }]
          NetworkInterfaces = [{
            DeviceIndex              = "0"
            AssociatePublicIpAddress = i == 0
            DeleteOnTermination      = true
            PrivateIpAddress         = ip
            SubnetId                 = { Ref = "Subnet" }
            GroupSet                 = concat([{ Ref = "Private" }], i == 0 ? [{ Ref = "Public" }] : [])
          }]
          UserData = base64encode(templatefile("${path.module}/bootstrap.sh.tftpl", {
            bucket   = aws_s3_bucket.artifacts.bucket
            id       = i + 1
            address  = ip
            peers    = local.peers
            hosts    = join(" ", local.addresses)
            launched = time_static.launch.rfc3339
          }))
          Tags = concat(local.tags, [{ Key = "Name", Value = "${local.project}-${i + 1}" }])
        }
    } })
    Outputs = {
      PublicIp = { Value = { "Fn::GetAtt" = ["Node1", "PublicIp"] } }
    }
  })
}

output "status_url" {
  value = "http://${aws_cloudformation_stack.cluster.outputs.PublicIp}/"
}

output "retirement_utc" {
  value = local.retirement
}

output "static_archive" {
  value = "s3://${aws_s3_bucket.artifacts.bucket}/status/"
}
