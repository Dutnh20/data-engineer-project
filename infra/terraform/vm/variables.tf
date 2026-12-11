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
  type = string
}

variable "machine_type" {
  type    = string
  default = "e2-standard-8"
}

variable "ops_ip" {
  description = "IP nội bộ của VM; infra/k8s/base/secret-store.yaml trỏ tới địa chỉ này."
  type        = string
  default     = "10.10.16.10"
}
