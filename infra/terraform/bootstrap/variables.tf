variable "project_id" {
  type = string
}

variable "region" {
  type    = string
  default = "asia-southeast1"
}

# Khai báo để dùng chung common.tfvars với các thư mục khác (bootstrap không dùng).
variable "zone" {
  type    = string
  default = "asia-southeast1-b"
}

variable "state_bucket" {
  type    = string
  default = ""
}
