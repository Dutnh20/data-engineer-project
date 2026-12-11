variable "project_id" {
  type = string
}

variable "region" {
  type    = string
  default = "asia-southeast1"
}

variable "zone" {
  type    = string
  default = "asia-southeast1-b"
}

variable "state_bucket" {
  type    = string
  default = ""
}

variable "billing_account" {
  type = string
}

variable "monthly_budget" {
  description = "Ngân sách mỗi tháng (đơn vị theo currency)."
  type        = number
}

variable "currency" {
  description = "Phải trùng tiền tệ của billing account."
  type        = string
  default     = "USD"
}

variable "alert_email" {
  type = string
}
