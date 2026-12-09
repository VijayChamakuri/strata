variable "name" {
  type    = string
  default = "live"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,19}$", var.name))
    error_message = "Use up to 20 lowercase letters, digits and hyphens, starting with a letter."
  }
}

variable "profile" {
  type    = string
  default = "conductor"
}

variable "image_tar" {
  type        = string
  description = "Path to a Docker archive containing the linux/arm64 image tagged strata:public."
}

variable "client_token_file" {
  type        = string
  description = "Path to the private Docker env file containing STRATA_CLIENT_TOKEN."
}

variable "gross_hourly_usd" {
  type        = number
  description = "Gross hourly projection emitted by scripts/public-cost.sh --hourly."
  validation {
    condition     = var.gross_hourly_usd > 0 && var.gross_hourly_usd * 744 < 20
    error_message = "The gross projection for a 31-day month must be below 20 USD."
  }
}

variable "cap_usd" {
  type    = number
  default = 40
  validation {
    condition     = var.cap_usd > 0 && var.cap_usd <= 40
    error_message = "The spend cap must be positive and at most 40 USD."
  }
}

variable "lifetime_minutes" {
  type    = number
  default = 86400
  validation {
    condition     = var.lifetime_minutes >= 10 && var.lifetime_minutes <= 86400 && floor(var.lifetime_minutes) == var.lifetime_minutes
    error_message = "The deadline must be 10 to 86400 minutes after provisioning starts."
  }
}

variable "guard_minutes" {
  type    = number
  default = 1440
  validation {
    condition     = var.guard_minutes >= 1 && var.guard_minutes <= 1440 && floor(var.guard_minutes) == var.guard_minutes
    error_message = "The spend check interval must be 1 to 1440 minutes."
  }
}
