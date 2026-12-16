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

data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  azs = slice(data.aws_availability_zones.available.names, 0, 2) # EKS bắt buộc subnet ở ít nhất 2 AZ
}

# DNS hostnames: node EKS đăng ký bằng tên DNS nội bộ, và VM ops gọi endpoint private của EKS qua DNS.
resource "aws_vpc" "edai" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = "edai-vpc" }
}

resource "aws_internet_gateway" "edai" {
  vpc_id = aws_vpc.edai.id
  tags   = { Name = "edai-igw" }
}

# shortcut: chỉ subnet public, không NAT Gateway (~0,06 USD/giờ). Node và VM có IP public nhưng security group
# chặn mọi chiều vào trừ IP của bạn; chuyển node sang subnet private + NAT khi chạy lâu dài.
resource "aws_subnet" "public" {
  count                   = length(local.azs)
  vpc_id                  = aws_vpc.edai.id
  availability_zone       = local.azs[count.index]
  cidr_block              = cidrsubnet(var.vpc_cidr, 4, count.index)
  map_public_ip_on_launch = true
  tags = {
    Name                     = "edai-public-${local.azs[count.index]}"
    "kubernetes.io/role/elb" = "1" # Service type LoadBalancer (NGINX) đặt load balancer ở các subnet này
  }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.edai.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.edai.id
  }
  tags = { Name = "edai-public" }
}

resource "aws_route_table_association" "public" {
  count          = length(aws_subnet.public)
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}

# VM ops: SSH (Ansible) và UI Jenkins/Vault/Langfuse chỉ mở cho IP của bạn. Pod EKS (VPC CNI cấp IP trong VPC)
# gọi Vault (External Secrets) và Langfuse (agent lấy system prompt) qua IP nội bộ.
resource "aws_security_group" "ops" {
  name        = "edai-ops"
  description = "EDAI ops VM: admin from authorized CIDRs, Vault/Langfuse from the VPC"
  vpc_id      = aws_vpc.edai.id

  dynamic "ingress" {
    for_each = [22, 3000, 8080, 8200]
    content {
      from_port   = ingress.value
      to_port     = ingress.value
      protocol    = "tcp"
      cidr_blocks = var.authorized_cidrs
    }
  }

  dynamic "ingress" {
    for_each = [3000, 8200]
    content {
      from_port   = ingress.value
      to_port     = ingress.value
      protocol    = "tcp"
      cidr_blocks = [var.vpc_cidr]
    }
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

output "vpc_id" {
  value = aws_vpc.edai.id
}

output "vpc_cidr" {
  value = var.vpc_cidr
}

output "public_subnet_ids" {
  value = aws_subnet.public[*].id
}

output "ops_security_group_id" {
  value = aws_security_group.ops.id
}
