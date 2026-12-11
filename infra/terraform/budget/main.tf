terraform {
  required_version = ">= 1.9"
  required_providers {
    google = { source = "hashicorp/google", version = "~> 7.0" }
  }
  backend "gcs" {}
}

# Budget API tính quota vào project chỉ định khi dùng credential người dùng (ADC).
provider "google" {
  project               = var.project_id
  region                = var.region
  user_project_override = true
  billing_project       = var.project_id
}

data "google_project" "this" {}

resource "google_monitoring_notification_channel" "email" {
  display_name = "EDAI budget email"
  type         = "email"
  labels = {
    email_address = var.alert_email
  }
}

# Cảnh báo khi chi phí tháng chạm 50%, 90%, 100% ngân sách (và 100% theo dự báo). Budget chỉ cảnh báo, không tự tắt tài nguyên.
resource "google_billing_budget" "monthly" {
  billing_account = var.billing_account
  display_name    = "edai-monthly"

  budget_filter {
    projects = ["projects/${data.google_project.this.number}"]
  }

  amount {
    specified_amount {
      currency_code = var.currency
      units         = tostring(var.monthly_budget)
    }
  }

  threshold_rules {
    threshold_percent = 0.5
  }
  threshold_rules {
    threshold_percent = 0.9
  }
  threshold_rules {
    threshold_percent = 1.0
  }
  threshold_rules {
    threshold_percent = 1.0
    spend_basis       = "FORECASTED_SPEND"
  }

  all_updates_rule {
    monitoring_notification_channels = [google_monitoring_notification_channel.email.id]
  }
}
