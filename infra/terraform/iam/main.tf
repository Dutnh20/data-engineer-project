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

# Service account của node GKE: chỉ đủ quyền ghi log/metric và kéo image (không dùng SA mặc định của Compute).
resource "google_service_account" "gke_nodes" {
  account_id   = "edai-gke-nodes"
  display_name = "EDAI GKE nodes"
}

resource "google_project_iam_member" "gke_nodes" {
  for_each = toset([
    "roles/artifactregistry.reader", "roles/logging.logWriter", "roles/monitoring.metricWriter",
    "roles/monitoring.viewer", "roles/stackdriver.resourceMetadata.writer",
  ])
  project = var.project_id
  role    = each.value
  member  = google_service_account.gke_nodes.member
}

# VM edai-ops: Jenkins đẩy image và deploy lên GKE bằng SA này, nên không cần key JSON nào.
resource "google_service_account" "ops_vm" {
  account_id   = "edai-ops-vm"
  display_name = "EDAI ops VM (Jenkins, Vault, Langfuse)"
}

resource "google_project_iam_member" "ops_vm" {
  for_each = toset([
    "roles/artifactregistry.writer", "roles/container.developer", "roles/logging.logWriter",
    "roles/monitoring.metricWriter",
  ])
  project = var.project_id
  role    = each.value
  member  = google_service_account.ops_vm.member
}

# Vault tự unseal bằng Cloud KMS: không phải cất unseal key ở đâu cả.
# Key ring của KMS không xóa được, nên tên phải cố định và không destroy.
resource "google_kms_key_ring" "edai" {
  name     = "edai"
  location = var.region
}

resource "google_kms_crypto_key" "vault_unseal" {
  name            = "vault-unseal"
  key_ring        = google_kms_key_ring.edai.id
  rotation_period = "7776000s"
  lifecycle {
    prevent_destroy = true
  }
}

resource "google_kms_crypto_key_iam_member" "vault_unseal" {
  crypto_key_id = google_kms_crypto_key.vault_unseal.id
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = google_service_account.ops_vm.member
}

# KMS seal của Vault còn cần đọc metadata của key.
resource "google_kms_crypto_key_iam_member" "vault_unseal_viewer" {
  crypto_key_id = google_kms_crypto_key.vault_unseal.id
  role          = "roles/cloudkms.viewer"
  member        = google_service_account.ops_vm.member
}

output "gke_nodes_sa" {
  value = google_service_account.gke_nodes.email
}

output "ops_vm_sa" {
  value = google_service_account.ops_vm.email
}

output "vault_kms" {
  value = {
    project    = var.project_id
    region     = var.region
    key_ring   = google_kms_key_ring.edai.name
    crypto_key = google_kms_crypto_key.vault_unseal.name
  }
}
