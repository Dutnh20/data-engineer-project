variable "region" {
  type    = string
  default = "ap-southeast-2"
}

variable "state_bucket" {
  type = string
}

variable "cluster_name" {
  type    = string
  default = "edai-eks"
}

# Cùng bản với cluster k3d local (kagent 1.x cần Kubernetes >= 1.37).
variable "kubernetes_version" {
  type    = string
  default = "1.37"
}

variable "node_instance_type" {
  type    = string
  default = "m7i-flex.large"
}

variable "node_count" {
  type    = number
  default = 2
}

variable "authorized_cidrs" {
  type = list(string)
}
