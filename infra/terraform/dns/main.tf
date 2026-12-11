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

# IP tĩnh khu vực cho Service LoadBalancer của NGINX Ingress Controller (giữ nguyên khi cài lại controller).
resource "google_compute_address" "ingress" {
  name         = "edai-ingress"
  region       = var.region
  address_type = "EXTERNAL"
  network_tier = "PREMIUM"
}

resource "google_dns_managed_zone" "edai" {
  name     = "edai-zone"
  dns_name = "${var.dns_domain}."
}

# Một bản ghi wildcard: mọi host *.edai.<domain> về NGINX, nên không cần external-dns.
resource "google_dns_record_set" "wildcard" {
  managed_zone = google_dns_managed_zone.edai.name
  name         = "*.edai.${var.dns_domain}."
  type         = "A"
  ttl          = 300
  rrdatas      = [google_compute_address.ingress.address]
}

output "ingress_ip" {
  value = google_compute_address.ingress.address
}

output "name_servers" {
  description = "Trỏ nameserver của domain (ở nhà đăng ký) về các máy này."
  value       = google_dns_managed_zone.edai.name_servers
}

output "base_domain" {
  value = "edai.${var.dns_domain}"
}
