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

data "aws_ssm_parameter" "ubuntu" {
  name = "/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id"
}

resource "aws_key_pair" "ops" {
  key_name   = "edai-ops"
  public_key = var.ssh_public_key
}

# VM chạy Jenkins, Vault, Langfuse bằng Docker Compose (cấu hình bằng Ansible, user `ubuntu`).
# IP nội bộ cố định: ClusterSecretStore (Vault) và cấu hình agent trỏ thẳng vào địa chỉ này.
resource "aws_instance" "ops" {
  ami                    = data.aws_ssm_parameter.ubuntu.value
  instance_type          = var.machine_type
  subnet_id              = data.terraform_remote_state.network.outputs.public_subnet_ids[0]
  private_ip             = var.ops_ip
  vpc_security_group_ids = [data.terraform_remote_state.network.outputs.ops_security_group_id]
  iam_instance_profile   = data.terraform_remote_state.iam.outputs.ops_instance_profile
  key_name               = aws_key_pair.ops.key_name

  # IMDSv2 bắt buộc; hop limit 2 để Vault và Jenkins chạy trong container vẫn lấy được credential của role VM.
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  root_block_device {
    volume_type = "gp3"
    volume_size = 50
    encrypted   = true
  }

  tags = { Name = "edai-ops" }

  lifecycle {
    ignore_changes = [ami] # Canonical ra AMI mới thì tham số SSM đổi; không vì thế mà tạo lại VM
  }
}

output "ops_public_ip" {
  value = aws_instance.ops.public_ip
}

output "ops_private_ip" {
  value = aws_instance.ops.private_ip
}

output "ssh" {
  value = "ssh ubuntu@${aws_instance.ops.public_ip}"
}
