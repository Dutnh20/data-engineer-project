variable "region" {
  type    = string
  default = "ap-southeast-2"
}

# Các image có Dockerfile theo docs/plan/12-repository-structure.md.
variable "images" {
  type = list(string)
  default = [
    "generator", "rag-tasks", "feature-repo", "ml", "purchase-model", "feature-mcp", "rag-mcp", "ml-mcp",
  ]
}
