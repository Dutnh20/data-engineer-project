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

data "terraform_remote_state" "network" {
  backend = "s3"
  config  = { bucket = var.state_bucket, key = "network/terraform.tfstate", region = var.region }
}

data "terraform_remote_state" "iam" {
  backend = "s3"
  config  = { bucket = var.state_bucket, key = "iam/terraform.tfstate", region = var.region }
}

locals {
  net = data.terraform_remote_state.network.outputs
  iam = data.terraform_remote_state.iam.outputs
}

data "aws_iam_policy_document" "eks_assume" {
  statement {
    actions = ["sts:AssumeRole", "sts:TagSession"]
    principals {
      type        = "Service"
      identifiers = ["eks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "cluster" {
  name               = "edai-eks-cluster"
  assume_role_policy = data.aws_iam_policy_document.eks_assume.json
}

resource "aws_iam_role_policy_attachment" "cluster" {
  role       = aws_iam_role.cluster.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKSClusterPolicy"
}

# Endpoint public chỉ cho IP của bạn; VM ops (Jenkins) gọi API qua endpoint private trong VPC.
# Quyền trong cluster chỉ qua access entry (API), không dùng ConfigMap aws-auth.
resource "aws_eks_cluster" "edai" {
  name                          = var.cluster_name
  version                       = var.kubernetes_version
  role_arn                      = aws_iam_role.cluster.arn
  bootstrap_self_managed_addons = false # vpc-cni, kube-proxy, coredns cài bằng aws_eks_addon bên dưới

  vpc_config {
    subnet_ids              = local.net.public_subnet_ids
    endpoint_private_access = true
    endpoint_public_access  = true
    public_access_cidrs     = var.authorized_cidrs
  }

  access_config {
    authentication_mode                         = "API"
    bootstrap_cluster_creator_admin_permissions = true
  }

  # Hết standard support thì nâng version, không tự chuyển sang extended support (đắt gấp 6 lần).
  upgrade_policy {
    support_type = "STANDARD"
  }

  depends_on = [aws_iam_role_policy_attachment.cluster]
}

# Security group do EKS tạo chỉ nhận traffic từ chính nó (control plane + node). Mở 443 cho VM ops để Jenkins gọi API
# và Vault gọi TokenReview khi External Secrets đăng nhập.
resource "aws_vpc_security_group_ingress_rule" "api_from_ops" {
  security_group_id            = aws_eks_cluster.edai.vpc_config[0].cluster_security_group_id
  referenced_security_group_id = local.net.ops_security_group_id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
  description                  = "EKS API from the ops VM"
}

# Add-on phải chạy trước khi node vào cluster: không có VPC CNI thì node không Ready.
resource "aws_eks_addon" "before_nodes" {
  for_each     = toset(["vpc-cni", "kube-proxy", "eks-pod-identity-agent"])
  cluster_name = aws_eks_cluster.edai.name
  addon_name   = each.value
}

# Một node group thay cho 4 pool của bản GKE: agent (gVisor) và vLLM (GPU) vẫn chạy ở máy local.
# m7i-flex.large (2 vCPU, 8 GB) là loại máy Free Tier của tài khoản.
resource "aws_eks_node_group" "platform" {
  cluster_name    = aws_eks_cluster.edai.name
  node_group_name = "platform"
  node_role_arn   = local.iam.eks_nodes_role_arn
  subnet_ids      = local.net.public_subnet_ids
  instance_types  = [var.node_instance_type]
  ami_type        = "AL2023_x86_64_STANDARD"
  disk_size       = 50
  labels          = { pool = "platform" }

  scaling_config {
    desired_size = var.node_count
    min_size     = 1
    max_size     = var.node_count + 1
  }

  update_config {
    max_unavailable = 1
  }

  depends_on = [aws_eks_addon.before_nodes]
}

resource "aws_eks_addon" "coredns" {
  cluster_name = aws_eks_cluster.edai.name
  addon_name   = "coredns"
  depends_on   = [aws_eks_node_group.platform]
}

# EBS CSI cho PersistentVolume (MinIO, PostgreSQL...). Controller gọi EC2 API bằng Pod Identity.
data "aws_iam_policy_document" "pod_identity_assume" {
  statement {
    actions = ["sts:AssumeRole", "sts:TagSession"]
    principals {
      type        = "Service"
      identifiers = ["pods.eks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "ebs_csi" {
  name               = "edai-ebs-csi"
  assume_role_policy = data.aws_iam_policy_document.pod_identity_assume.json
}

resource "aws_iam_role_policy_attachment" "ebs_csi" {
  role       = aws_iam_role.ebs_csi.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonEBSCSIDriverPolicy"
}

resource "aws_eks_addon" "ebs_csi" {
  cluster_name         = aws_eks_cluster.edai.name
  addon_name           = "aws-ebs-csi-driver"
  configuration_values = jsonencode({ defaultStorageClass = { enabled = true } }) # StorageClass gp3 mặc định
  pod_identity_association {
    role_arn        = aws_iam_role.ebs_csi.arn
    service_account = "ebs-csi-controller-sa"
  }
  depends_on = [aws_eks_node_group.platform, aws_iam_role_policy_attachment.ebs_csi]
}

# Jenkins trên VM ops deploy chart ứng dụng bằng role của VM: quyền admin trong mọi namespace,
# nhưng không tạo namespace/CRD (tương đương roles/container.developer của bản GKE).
resource "aws_eks_access_entry" "ops_vm" {
  cluster_name  = aws_eks_cluster.edai.name
  principal_arn = local.iam.ops_vm_role_arn
}

resource "aws_eks_access_policy_association" "ops_vm" {
  cluster_name  = aws_eks_cluster.edai.name
  principal_arn = aws_eks_access_entry.ops_vm.principal_arn
  policy_arn    = "arn:aws:eks::aws:cluster-access-policy/AmazonEKSAdminPolicy"
  access_scope {
    type = "cluster"
  }
}

output "cluster_name" {
  value = aws_eks_cluster.edai.name
}

output "update_kubeconfig" {
  value = "aws eks update-kubeconfig --name ${aws_eks_cluster.edai.name} --region ${var.region} --profile edai"
}

output "endpoint" {
  value = aws_eks_cluster.edai.endpoint
}

output "ca_certificate" {
  value     = aws_eks_cluster.edai.certificate_authority[0].data
  sensitive = true
}
