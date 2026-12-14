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

variable "dns_domain" {
  description = "Domain mà Cloud DNS quản lý, ví dụ example.com (host sẽ là *.edai.example.com)."
  type        = string
}
