# Optional: monthly budget with alert thresholds. Budgets ALERT; they do not cap spend.
# Needs Billing Account Administrator or Costs Manager on the billing account.
resource "google_billing_budget" "project" {
  count    = var.billing_account_id == "" ? 0 : 1
  provider = google.billing

  billing_account = var.billing_account_id
  display_name    = "${var.name_prefix}-explore-${var.project_id}"

  budget_filter {
    projects = ["projects/${data.google_project.this.number}"]
  }

  amount {
    specified_amount {
      currency_code = var.budget_currency
      units         = tostring(var.budget_amount)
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

  depends_on = [google_project_service.enabled]
}
