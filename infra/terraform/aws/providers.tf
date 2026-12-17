# Terraform AWS provider configuration with the region and default tags for
# every resource.
#
# Author: Animesh Kumar Dubey

provider "aws" {
  region = var.region

  # Every taggable resource gets these tags; resources add a Name tag where it helps in the console.
  default_tags {
    tags = local.tags
  }
}
