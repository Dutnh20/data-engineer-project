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

# Snapshot của Agent Substrate (warm pool). Snapshot cũ tự xóa sau 30 ngày.
resource "google_storage_bucket" "substrate_snapshots" {
  name                        = "${var.project_id}-edai-substrate-snapshots"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  lifecycle_rule {
    condition {
      age = 30
    }
    action {
      type = "Delete"
    }
  }
}

# Substrate đọc/ghi bucket qua Workload Identity (không có key JSON).
resource "google_service_account" "substrate" {
  account_id   = "edai-substrate"
  display_name = "Agent Substrate snapshots"
}

resource "google_storage_bucket_iam_member" "substrate" {
  bucket = google_storage_bucket.substrate_snapshots.name
  role   = "roles/storage.objectAdmin"
  member = google_service_account.substrate.member
}

# shortcut: tên KSA của Substrate lấy từ biến; đối chiếu với chart Substrate khi cài phần agent rồi mới apply.
resource "google_service_account_iam_member" "substrate_wi" {
  count              = var.substrate_ksa == "" ? 0 : 1
  service_account_id = google_service_account.substrate.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project_id}.svc.id.goog[${var.substrate_ksa}]"
}

output "substrate_bucket" {
  value = google_storage_bucket.substrate_snapshots.name
}

output "substrate_sa" {
  value = google_service_account.substrate.email
}
