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

variable "gke_cidr" {
  type    = string
  default = "10.10.0.0/20"
}

variable "ops_cidr" {
  type    = string
  default = "10.10.16.0/24"
}

variable "pods_cidr" {
  type    = string
  default = "10.20.0.0/14"
}

variable "services_cidr" {
  type    = string
  default = "10.30.0.0/20"
}

variable "master_cidr" {
  type    = string
  default = "172.16.0.0/28"
}
