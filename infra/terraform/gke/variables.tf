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

variable "authorized_cidrs" {
  description = "Dải IP được gọi control plane (máy của bạn). Subnet ops của VM luôn được thêm."
  type        = list(string)
}

variable "release_channel" {
  description = "kagent 1.0 + Agent Substrate cần Kubernetes >= 1.37; nếu kênh REGULAR chưa có thì đổi sang RAPID."
  type        = string
  default     = "REGULAR"
}

variable "gpu_spot" {
  description = "Spot rẻ hơn nhiều nhưng máy có thể bị thu hồi giữa buổi demo/benchmark."
  type        = bool
  default     = false
}
