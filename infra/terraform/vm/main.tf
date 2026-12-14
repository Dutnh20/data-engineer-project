terraform {
  required_version = ">= 1.9"
  required_providers {
    google = { source = "hashicorp/google", version = "~> 7.0" }
  }
  backend "gcs" {}
}

provider "google" {
  project = var.project_id
  region  = var.region
}

data "terraform_remote_state" "network" {
  backend = "gcs"
  config  = { bucket = var.state_bucket, prefix = "network" }
}

data "terraform_remote_state" "iam" {
  backend = "gcs"
  config  = { bucket = var.state_bucket, prefix = "iam" }
}

# IP nội bộ cố định: ClusterSecretStore (Vault) và cấu hình agent trỏ thẳng vào địa chỉ này.
resource "google_compute_address" "ops_internal" {
  name         = "edai-ops-internal"
  region       = var.region
  subnetwork   = data.terraform_remote_state.network.outputs.ops_subnet_id
  address_type = "INTERNAL"
  address      = var.ops_ip
}

# VM chạy Jenkins, Vault, Langfuse bằng Docker Compose (cấu hình bằng Ansible). Không có IP public.
resource "google_compute_instance" "ops" {
  name                      = "edai-ops"
  zone                      = var.zone
  machine_type              = var.machine_type
  tags                      = ["edai-ops"]
  allow_stopping_for_update = true

  boot_disk {
    initialize_params {
      image = "ubuntu-os-cloud/ubuntu-2404-lts-amd64"
      size  = 200
      type  = "pd-balanced"
    }
  }

  network_interface {
    subnetwork = data.terraform_remote_state.network.outputs.ops_subnet_id
    network_ip = google_compute_address.ops_internal.address
  }

  service_account {
    email  = data.terraform_remote_state.iam.outputs.ops_vm_sa
    scopes = ["cloud-platform"]
  }

  shielded_instance_config {
    enable_secure_boot = true
  }

  metadata = {
    enable-oslogin = "TRUE"
  }
}

output "ops_internal_ip" {
  value = google_compute_address.ops_internal.address
}

output "ssh" {
  value = "gcloud compute ssh edai-ops --zone ${var.zone} --tunnel-through-iap"
}
