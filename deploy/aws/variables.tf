variable "aws_region" {
  type    = string
  default = "us-east-2"
}

variable "aws_profile" {
  type    = string
  default = "conductor"
}

variable "availability_zone" {
  type    = string
  default = "us-east-2a"
}

variable "instance_type" {
  type    = string
  default = "i4i.xlarge"
}

variable "root_volume_gb" {
  type    = number
  default = 20
}

variable "operator_cidr" {
  type = string

  validation {
    condition     = can(cidrnetmask(var.operator_cidr)) && endswith(var.operator_cidr, "/32") && var.operator_cidr != "0.0.0.0/0"
    error_message = "operator_cidr must be a single host /32 CIDR."
  }
}

variable "ssh_public_key" {
  type      = string
  sensitive = true
}
