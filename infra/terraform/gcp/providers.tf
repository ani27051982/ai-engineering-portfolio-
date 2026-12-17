# Terraform Google provider configuration with project, region and default
# labels.
#
# Author: Animesh Kumar Dubey

provider "google" {
  project = var.project_id
  region  = var.region

  # Applied to every resource that supports labels.
  default_labels = local.labels
}
