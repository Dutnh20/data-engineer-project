variable "region" {
  type    = string
  default = "ap-southeast-2"
}

variable "state_bucket" {
  type = string
}

variable "machine_type" {
  type    = string
  default = "m7i-flex.large"
}

# Trong subnet public đầu tiên (10.10.0.0/20); trùng ops_ip của inventory Ansible cho AWS.
variable "ops_ip" {
  type    = string
  default = "10.10.0.10"
}

variable "ssh_public_key" {
  type = string
}
