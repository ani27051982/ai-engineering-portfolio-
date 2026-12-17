# Author: Animesh Kumar Dubey

# TFLint configuration shared by the three root modules (run with `tflint --recursive` from infra/terraform
# or `tflint --chdir=<cloud>`). Only the bundled Terraform language ruleset is enabled: the cloud rulesets
# (tflint-ruleset-aws, -azurerm, -google) are plugins downloaded at `tflint --init` and can be added here.

config {
  call_module_type = "none"
}

plugin "terraform" {
  enabled = true
  preset  = "recommended"
}

rule "terraform_naming_convention" {
  enabled = true
}

rule "terraform_documented_variables" {
  enabled = true
}

rule "terraform_documented_outputs" {
  enabled = true
}

rule "terraform_typed_variables" {
  enabled = true
}

rule "terraform_unused_declarations" {
  enabled = true
}
