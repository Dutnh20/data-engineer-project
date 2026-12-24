terraform {
  required_version = ">= 1.11"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }
  backend "s3" {
    use_lockfile = true
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { project = "edai", managed-by = "terraform" }
  }
}

data "aws_caller_identity" "me" {}

# Một bucket cho artifact trên cloud: snapshot của Agent Substrate (prefix substrate/, tự xoá sau 30 ngày)
# và artifact MLflow (prefix mlflow/). force_destroy: bucket của bản demo, destroy xoá luôn object.
resource "aws_s3_bucket" "artifacts" {
  bucket        = "edai-artifacts-${data.aws_caller_identity.me.account_id}"
  force_destroy = true
}

resource "aws_s3_bucket_lifecycle_configuration" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id
  rule {
    id     = "expire-substrate-snapshots"
    status = "Enabled"
    filter {
      prefix = "substrate/"
    }
    expiration {
      days = 30
    }
  }
}

# Pod đọc/ghi bucket qua EKS Pod Identity (không có access key).
data "aws_iam_policy_document" "pod_identity_assume" {
  statement {
    actions = ["sts:AssumeRole", "sts:TagSession"]
    principals {
      type        = "Service"
      identifiers = ["pods.eks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "artifacts" {
  name               = "edai-artifacts"
  assume_role_policy = data.aws_iam_policy_document.pod_identity_assume.json
}

resource "aws_iam_role_policy" "artifacts" {
  name = "edai-artifacts"
  role = aws_iam_role.artifacts.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["s3:ListBucket"], Resource = aws_s3_bucket.artifacts.arn },
      { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"], Resource = "${aws_s3_bucket.artifacts.arn}/*" },
    ]
  })
}

# shortcut: ServiceAccount (namespace/tên) lấy từ biến và chỉ gắn được khi cluster đã có; apply lại thư mục này
# sau eks/ khi đã biết tên ServiceAccount trong chart Substrate/MLflow.
resource "aws_eks_pod_identity_association" "artifacts" {
  for_each        = toset(var.artifact_service_accounts)
  cluster_name    = var.cluster_name
  namespace       = split("/", each.value)[0]
  service_account = split("/", each.value)[1]
  role_arn        = aws_iam_role.artifacts.arn
}

output "artifacts_bucket" {
  value = aws_s3_bucket.artifacts.bucket
}

output "artifacts_role_arn" {
  value = aws_iam_role.artifacts.arn
}
