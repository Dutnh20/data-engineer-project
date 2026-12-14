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

locals {
  net        = data.terraform_remote_state.network.outputs
  node_sa    = data.terraform_remote_state.iam.outputs.gke_nodes_sa
  node_scope = ["https://www.googleapis.com/auth/cloud-platform"]
}

# Standard (không Autopilot) vì Agent Substrate và GKE Sandbox cần node pool tự quản lý.
# Zonal vì Persistent Disk gắn với một zone; cluster zonal cũng rẻ hơn regional.
resource "google_container_cluster" "edai" {
  name                     = "edai-gke"
  location                 = var.zone
  network                  = local.net.network_id
  subnetwork               = local.net.gke_subnet_id
  remove_default_node_pool = true
  initial_node_count       = 1
  deletion_protection      = true
  datapath_provider        = "ADVANCED_DATAPATH" # Dataplane V2: NetworkPolicy có hiệu lực
  networking_mode          = "VPC_NATIVE"

  release_channel {
    channel = var.release_channel
  }

  ip_allocation_policy {
    cluster_secondary_range_name  = "pods"
    services_secondary_range_name = "services"
  }

  private_cluster_config {
    enable_private_nodes    = true
    enable_private_endpoint = false
    master_ipv4_cidr_block  = local.net.master_cidr
  }

  master_authorized_networks_config {
    dynamic "cidr_blocks" {
      for_each = concat(var.authorized_cidrs, [local.net.ops_cidr])
      content {
        cidr_block = cidr_blocks.value
      }
    }
  }

  workload_identity_config {
    workload_pool = "${var.project_id}.svc.id.goog"
  }

  addons_config {
    gce_persistent_disk_csi_driver_config {
      enabled = true
    }
  }
}

# platform: mọi thứ stateful, controller, observability, task Airflow. Không taint, nên pod không chỉ định pool sẽ vào đây.
resource "google_container_node_pool" "platform" {
  name     = "platform"
  cluster  = google_container_cluster.edai.id
  location = var.zone
  autoscaling {
    min_node_count = 2
    max_node_count = 3
  }
  node_config {
    machine_type    = "e2-standard-8"
    disk_type       = "pd-balanced"
    disk_size_gb    = 100
    service_account = local.node_sa
    oauth_scopes    = local.node_scope
    tags            = ["edai-gke-node"]
    labels          = { pool = "platform" }
    workload_metadata_config {
      mode = "GKE_METADATA"
    }
    shielded_instance_config {
      enable_secure_boot = true
    }
  }
  management {
    auto_repair  = true
    auto_upgrade = true
  }
}

# serving: dịch vụ stateless autoscale (Web API/MCP, KServe, agentgateway, NGINX). Chỉ pod có toleration mới vào.
resource "google_container_node_pool" "serving" {
  name     = "serving"
  cluster  = google_container_cluster.edai.id
  location = var.zone
  autoscaling {
    min_node_count = 1
    max_node_count = 4
  }
  node_config {
    machine_type    = "e2-standard-4"
    disk_type       = "pd-balanced"
    disk_size_gb    = 50
    service_account = local.node_sa
    oauth_scopes    = local.node_scope
    tags            = ["edai-gke-node"]
    labels          = { pool = "serving" }
    taint {
      key    = "workload"
      value  = "serving"
      effect = "NO_SCHEDULE"
    }
    workload_metadata_config {
      mode = "GKE_METADATA"
    }
    shielded_instance_config {
      enable_secure_boot = true
    }
  }
  management {
    auto_repair  = true
    auto_upgrade = true
  }
}

# agents: code agent chạy trong gVisor (GKE Sandbox tự thêm taint sandbox.gke.io/runtime=gvisor).
resource "google_container_node_pool" "agents" {
  name     = "agents"
  cluster  = google_container_cluster.edai.id
  location = var.zone
  autoscaling {
    min_node_count = 1
    max_node_count = 3
  }
  node_config {
    machine_type    = "e2-standard-4"
    image_type      = "COS_CONTAINERD"
    disk_type       = "pd-balanced"
    disk_size_gb    = 50
    service_account = local.node_sa
    oauth_scopes    = local.node_scope
    tags            = ["edai-gke-node"]
    labels          = { pool = "agents" }
    sandbox_config {
      type = "GVISOR"
    }
    workload_metadata_config {
      mode = "GKE_METADATA"
    }
    shielded_instance_config {
      enable_secure_boot = true
    }
  }
  management {
    auto_repair  = true
    auto_upgrade = true
  }
}

# gpu: chỉ vLLM. Tối thiểu 0 node: scale vLLM về 0 replica là autoscaler tự xóa máy GPU.
resource "google_container_node_pool" "gpu" {
  name               = "gpu"
  cluster            = google_container_cluster.edai.id
  location           = var.zone
  initial_node_count = 0
  autoscaling {
    min_node_count = 0
    max_node_count = 1
  }
  node_config {
    machine_type    = "g2-standard-8"
    spot            = var.gpu_spot
    disk_type       = "pd-balanced"
    disk_size_gb    = 200
    service_account = local.node_sa
    oauth_scopes    = local.node_scope
    tags            = ["edai-gke-node"]
    labels          = { pool = "gpu" }
    guest_accelerator {
      type  = "nvidia-l4"
      count = 1
      gpu_driver_installation_config {
        gpu_driver_version = "LATEST"
      }
    }
    workload_metadata_config {
      mode = "GKE_METADATA"
    }
    shielded_instance_config {
      enable_secure_boot = true
    }
  }
  management {
    auto_repair  = true
    auto_upgrade = true
  }
}

output "cluster_name" {
  value = google_container_cluster.edai.name
}

output "get_credentials" {
  value = "gcloud container clusters get-credentials ${google_container_cluster.edai.name} --zone ${var.zone} --project ${var.project_id}"
}

output "endpoint" {
  value = google_container_cluster.edai.endpoint
}

output "private_endpoint" {
  value = google_container_cluster.edai.private_cluster_config[0].private_endpoint
}

output "ca_certificate" {
  value     = google_container_cluster.edai.master_auth[0].cluster_ca_certificate
  sensitive = true
}
