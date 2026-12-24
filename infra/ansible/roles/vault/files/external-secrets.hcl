# External Secrets Operator trên GKE chỉ được đọc secret của dự án.
path "secret/data/edai/*" {
  capabilities = ["read"]
}

path "secret/metadata/edai/*" {
  capabilities = ["read", "list"]
}
