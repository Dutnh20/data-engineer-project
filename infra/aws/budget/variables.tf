variable "region" {
  type    = string
  default = "ap-southeast-2"
}

variable "monthly_budget" {
  type    = number
  default = 20
}

variable "alert_email" {
  type = string
}
