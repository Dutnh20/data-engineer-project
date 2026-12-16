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

data "aws_iam_policy_document" "ec2_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

# Role của node EKS: chỉ đủ để vào cluster, cấp IP cho pod (VPC CNI) và kéo image từ ECR.
# Pod nào cần gọi AWS thì dùng EKS Pod Identity với role riêng, không dùng quyền của node.
resource "aws_iam_role" "eks_nodes" {
  name               = "edai-eks-nodes"
  assume_role_policy = data.aws_iam_policy_document.ec2_assume.json
}

resource "aws_iam_role_policy_attachment" "eks_nodes" {
  for_each   = toset(["AmazonEKSWorkerNodePolicy", "AmazonEKS_CNI_Policy", "AmazonEC2ContainerRegistryPullOnly"])
  role       = aws_iam_role.eks_nodes.name
  policy_arn = "arn:aws:iam::aws:policy/${each.value}"
}

# VM edai-ops: Jenkins đẩy image lên ECR và deploy lên EKS bằng role này, nên không có access key nào trên VM.
resource "aws_iam_role" "ops_vm" {
  name               = "edai-ops-vm"
  assume_role_policy = data.aws_iam_policy_document.ec2_assume.json
}

resource "aws_iam_role_policy_attachment" "ops_vm_ecr" {
  role       = aws_iam_role.ops_vm.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryPowerUser"
}

resource "aws_iam_role_policy" "ops_vm" {
  name = "edai-ops"
  role = aws_iam_role.ops_vm.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      # `aws eks update-kubeconfig`; quyền trong cluster do access entry ở eks/ quyết định.
      { Effect = "Allow", Action = ["eks:DescribeCluster"], Resource = "*" },
      { Effect = "Allow", Action = ["kms:Encrypt", "kms:Decrypt", "kms:DescribeKey"], Resource = aws_kms_key.vault_unseal.arn },
    ]
  })
}

resource "aws_iam_instance_profile" "ops_vm" {
  name = "edai-ops-vm"
  role = aws_iam_role.ops_vm.name
}

# Vault tự unseal bằng AWS KMS qua role của VM: không có unseal key nào phải cất giữ.
# Xoá stack thì key chờ 7 ngày mới bị xoá hẳn (mức tối thiểu của KMS).
resource "aws_kms_key" "vault_unseal" {
  description             = "EDAI Vault auto-unseal"
  deletion_window_in_days = 7
  enable_key_rotation     = true
}

resource "aws_kms_alias" "vault_unseal" {
  name          = "alias/edai-vault-unseal"
  target_key_id = aws_kms_key.vault_unseal.key_id
}

output "eks_nodes_role_arn" {
  value = aws_iam_role.eks_nodes.arn
}

output "ops_vm_role_arn" {
  value = aws_iam_role.ops_vm.arn
}

output "ops_instance_profile" {
  value = aws_iam_instance_profile.ops_vm.name
}

output "vault_kms" {
  value = {
    region     = var.region
    kms_key_id = aws_kms_key.vault_unseal.key_id
  }
}
