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

resource "google_compute_network" "vpc" {
  name                    = "edai-vpc"
  auto_create_subnetworks = false
}

# Subnet cho node GKE, với dải phụ cho pod và service (cluster VPC-native).
resource "google_compute_subnetwork" "gke" {
  name                     = "gke"
  region                   = var.region
  network                  = google_compute_network.vpc.id
  ip_cidr_range            = var.gke_cidr
  private_ip_google_access = true
  secondary_ip_range {
    range_name    = "pods"
    ip_cidr_range = var.pods_cidr
  }
  secondary_ip_range {
    range_name    = "services"
    ip_cidr_range = var.services_cidr
  }
}

resource "google_compute_subnetwork" "ops" {
  name                     = "ops"
  region                   = var.region
  network                  = google_compute_network.vpc.id
  ip_cidr_range            = var.ops_cidr
  private_ip_google_access = true
}

# Node và VM không có IP public: ra Internet (kéo image, model) qua Cloud NAT.
resource "google_compute_router" "router" {
  name    = "edai-router"
  region  = var.region
  network = google_compute_network.vpc.id
}

resource "google_compute_router_nat" "nat" {
  name                               = "edai-nat"
  router                             = google_compute_router.router.name
  region                             = var.region
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "ALL_SUBNETWORKS_ALL_IP_RANGES"
  log_config {
    enable = true
    filter = "ERRORS_ONLY"
  }
}

# SSH (Ansible) và UI Jenkins/Vault/Langfuse chỉ vào được qua IAP tunnel.
resource "google_compute_firewall" "iap_to_ops" {
  name          = "allow-iap-to-ops"
  network       = google_compute_network.vpc.id
  direction     = "INGRESS"
  source_ranges = ["35.235.240.0/20"]
  target_tags   = ["edai-ops"]
  allow {
    protocol = "tcp"
    ports    = ["22", "3000", "8080", "8200"]
  }
}

# Pod trên GKE gọi Vault (External Secrets) và Langfuse (agent lấy system prompt) qua IP nội bộ.
resource "google_compute_firewall" "pods_to_ops" {
  name          = "allow-gke-to-ops"
  network       = google_compute_network.vpc.id
  direction     = "INGRESS"
  source_ranges = [var.pods_cidr, var.gke_cidr]
  target_tags   = ["edai-ops"]
  allow {
    protocol = "tcp"
    ports    = ["3000", "8200"]
  }
}

# Cluster private: control plane chỉ tự mở 443/10250 tới node; webhook của các operator dùng cổng khác.
resource "google_compute_firewall" "master_to_webhooks" {
  name          = "allow-gke-master-webhooks"
  network       = google_compute_network.vpc.id
  direction     = "INGRESS"
  source_ranges = [var.master_cidr]
  target_tags   = ["edai-gke-node"]
  allow {
    protocol = "tcp"
    ports    = ["8443", "9443", "15017"]
  }
}

output "network_id" {
  value = google_compute_network.vpc.id
}

output "gke_subnet_id" {
  value = google_compute_subnetwork.gke.id
}

output "ops_subnet_id" {
  value = google_compute_subnetwork.ops.id
}

output "ops_cidr" {
  value = var.ops_cidr
}

output "pods_cidr" {
  value = var.pods_cidr
}

output "master_cidr" {
  value = var.master_cidr
}
