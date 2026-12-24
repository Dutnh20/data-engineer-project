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

variable "substrate_ksa" {
  description = "<namespace>/<serviceaccount> của Agent Substrate; để trống thì chưa tạo binding Workload Identity."
  type        = string
  default     = ""
}
