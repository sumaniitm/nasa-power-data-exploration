terraform {
  # >= 1.11 for write-only attributes (password_wo / secret_data_wo) and
  # ephemeral resources, which keep the DB password out of state.
  required_version = ">= 1.11.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 8.12"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.7"
    }
  }

  # Remote state: copy backend.tf.example -> backend.tf and set the bucket.
}
