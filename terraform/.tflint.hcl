# tflint for both configurations (CI: the terraform job). The terraform ruleset is bundled
# with tflint, so no plugin is downloaded.
plugin "terraform" {
  enabled = true
  preset  = "recommended"
}

# Beyond the recommended preset: every variable and output says what it is for, and names
# follow the usual snake_case.
rule "terraform_documented_variables" {
  enabled = true
}

rule "terraform_documented_outputs" {
  enabled = true
}

rule "terraform_naming_convention" {
  enabled = true
}

rule "terraform_unused_required_providers" {
  enabled = true
}
