variable "region" {
  type    = string
  default = "ap-southeast-2"
}

variable "cluster_name" {
  type    = string
  default = "edai-eks"
}

# Dạng "namespace/serviceaccount", ví dụ ["mlflow/mlflow"]. Để trống khi cluster chưa có.
variable "artifact_service_accounts" {
  type    = list(string)
  default = []
  validation {
    condition     = alltrue([for sa in var.artifact_service_accounts : length(split("/", sa)) == 2])
    error_message = "Each entry must be namespace/serviceaccount."
  }
}
