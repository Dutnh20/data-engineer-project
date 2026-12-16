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

# ECR cần một repository cho mỗi image (khác Artifact Registry). force_delete: destroy sau demo xoá luôn image.
resource "aws_ecr_repository" "images" {
  for_each     = toset(var.images)
  name         = "edai/${each.value}"
  force_delete = true
  image_scanning_configuration {
    scan_on_push = true
  }
}

# Giữ 10 image gần nhất của mỗi repository, xoá phần còn lại để không tốn tiền lưu trữ.
resource "aws_ecr_lifecycle_policy" "keep_recent" {
  for_each   = aws_ecr_repository.images
  repository = each.value.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep the 10 most recent images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 10 }
      action       = { type = "expire" }
    }]
  })
}

output "registry" {
  value = split("/", values(aws_ecr_repository.images)[0].repository_url)[0]
}

output "repository_urls" {
  value = { for name, repo in aws_ecr_repository.images : name => repo.repository_url }
}
