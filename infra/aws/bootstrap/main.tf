# Chạy một lần với state local: tạo bucket S3 chứa state cho các thư mục còn lại.
terraform {
  required_version = ">= 1.11"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { project = "edai", managed-by = "terraform" }
  }
}

data "aws_caller_identity" "me" {}

# Tên bucket S3 phải duy nhất toàn cầu: gắn account ID. S3 tự mã hoá và chặn public cho bucket mới.
resource "aws_s3_bucket" "tfstate" {
  bucket = "edai-tfstate-${data.aws_caller_identity.me.account_id}"
  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_versioning" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id
  versioning_configuration {
    status = "Enabled"
  }
}

# Giữ 10 phiên bản cũ của mỗi file state, xoá phần còn lại.
resource "aws_s3_bucket_lifecycle_configuration" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id
  rule {
    id     = "keep-10-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration {
      noncurrent_days           = 1
      newer_noncurrent_versions = 10
    }
  }
}

output "state_bucket" {
  value = aws_s3_bucket.tfstate.bucket
}
