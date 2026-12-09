data "aws_ami" "ubuntu" {
  most_recent = true
  owners      = ["099720109477"]

  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]
  }

  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

locals {
  nvme_user_data = <<-EOF
    #!/usr/bin/env bash
    set -euo pipefail
    ROOT_DEV=$(findmnt -no SOURCE / | sed 's/p[0-9]*$//')
    NVME_DEV=""
    for dev in /dev/disk/by-id/nvme-Amazon_EC2_NVMe_Instance_Storage_*; do
      [ -e "$dev" ] || continue
      case "$dev" in *-part*) continue ;; esac
      REAL=$(readlink -f "$dev")
      if [ "$REAL" != "$ROOT_DEV" ]; then
        NVME_DEV="$REAL"
        break
      fi
    done
    if [ -z "$NVME_DEV" ]; then
      for dev in /dev/nvme[0-9]n1; do
        [ -b "$dev" ] || continue
        if [ "$dev" != "$ROOT_DEV" ]; then
          NVME_DEV="$dev"
          break
        fi
      done
    fi
    if [ -z "$NVME_DEV" ]; then
      echo "no local NVMe device found" >&2
      exit 1
    fi
    mkfs.ext4 -F "$NVME_DEV"
    mkdir -p /data
    mount -o noatime "$NVME_DEV" /data
    chown ubuntu:ubuntu /data
    echo "$NVME_DEV" > /data/.nvme-device
    touch /data/.nvme-ready
  EOF
}

resource "aws_vpc" "main" {
  cidr_block           = "10.70.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = {
    Name    = "strata-m7-vpc"
    project = "strata-m7"
  }
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id

  tags = {
    Name    = "strata-m7-igw"
    project = "strata-m7"
  }
}

resource "aws_subnet" "main" {
  vpc_id                  = aws_vpc.main.id
  cidr_block              = "10.70.1.0/24"
  availability_zone       = var.availability_zone
  map_public_ip_on_launch = true

  tags = {
    Name    = "strata-m7-subnet"
    project = "strata-m7"
  }
}

resource "aws_route_table" "main" {
  vpc_id = aws_vpc.main.id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }

  tags = {
    Name    = "strata-m7-rt"
    project = "strata-m7"
  }
}

resource "aws_route_table_association" "main" {
  subnet_id      = aws_subnet.main.id
  route_table_id = aws_route_table.main.id
}

resource "aws_placement_group" "cluster" {
  name     = "strata-m7-cluster"
  strategy = "cluster"

  tags = {
    Name    = "strata-m7-cluster"
    project = "strata-m7"
  }
}

resource "aws_security_group" "cluster" {
  name        = "strata-m7-sg"
  description = "Intra-VPC traffic and operator SSH only"
  vpc_id      = aws_vpc.main.id

  ingress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = [aws_vpc.main.cidr_block]
  }

  ingress {
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = [var.operator_cidr]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name    = "strata-m7-sg"
    project = "strata-m7"
  }
}

resource "aws_key_pair" "m7" {
  key_name   = "strata-m7-ephemeral"
  public_key = var.ssh_public_key

  tags = {
    Name    = "strata-m7-ephemeral"
    project = "strata-m7"
  }
}

resource "aws_instance" "server" {
  count                       = 3
  ami                         = data.aws_ami.ubuntu.id
  instance_type               = var.instance_type
  subnet_id                   = aws_subnet.main.id
  vpc_security_group_ids      = [aws_security_group.cluster.id]
  placement_group             = aws_placement_group.cluster.id
  key_name                    = aws_key_pair.m7.key_name
  associate_public_ip_address = true
  user_data                   = local.nvme_user_data

  root_block_device {
    volume_type           = "gp3"
    volume_size           = var.root_volume_gb
    delete_on_termination = true
  }

  metadata_options {
    http_tokens = "required"
  }

  tags = {
    Name    = "strata-m7-server-${count.index + 1}"
    role    = "server"
    project = "strata-m7"
  }
}

resource "aws_instance" "client" {
  ami                         = data.aws_ami.ubuntu.id
  instance_type               = var.instance_type
  subnet_id                   = aws_subnet.main.id
  vpc_security_group_ids      = [aws_security_group.cluster.id]
  placement_group             = aws_placement_group.cluster.id
  key_name                    = aws_key_pair.m7.key_name
  associate_public_ip_address = true
  user_data                   = local.nvme_user_data

  root_block_device {
    volume_type           = "gp3"
    volume_size           = var.root_volume_gb
    delete_on_termination = true
  }

  metadata_options {
    http_tokens = "required"
  }

  tags = {
    Name    = "strata-m7-client"
    role    = "client"
    project = "strata-m7"
  }
}
