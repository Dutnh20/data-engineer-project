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

resource "google_artifact_registry_repository" "edai" {
  repository_id = "edai"
  location      = var.region
  format        = "DOCKER"
  description   = "Image của EDAI (Jenkins build trên VM edai-ops rồi đẩy lên đây)"

  # Giữ 10 bản gần nhất của mỗi image, xóa phần còn lại để không tốn tiền lưu trữ.
  cleanup_policies {
    id     = "keep-recent"
    action = "KEEP"
    most_recent_versions {
      keep_count = 10
    }
  }
  cleanup_policies {
    id     = "delete-old"
    action = "DELETE"
    condition {
      older_than = "2592000s"
    }
  }
}

output "repository_url" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.edai.repository_id}"
}
