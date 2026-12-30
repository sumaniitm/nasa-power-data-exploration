provider "google" {
  project        = var.project_id
  region         = var.region
  zone           = var.zone
  default_labels = local.labels
}

# The Budgets API rejects calls without a quota project when you authenticate
# with user ADC, so the budget uses its own provider alias.
provider "google" {
  alias                 = "billing"
  project               = var.project_id
  user_project_override = true
  billing_project       = var.project_id
}
