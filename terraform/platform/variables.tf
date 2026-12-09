# Secrets come from .env: k8s/up.sh exports them as TF_VAR_* variables. They are ephemeral,
# so Terraform can only pass them to write-only arguments and never writes them to a plan
# file or to the state.

variable "s3_access_key" {
  description = "Access key of the object store (S3_ACCESS_KEY in .env)."
  type        = string
  sensitive   = true
  ephemeral   = true
}

variable "s3_secret_key" {
  description = "Secret key of the object store (S3_SECRET_KEY in .env)."
  type        = string
  sensitive   = true
  ephemeral   = true
}

variable "airflow_db_password" {
  description = "Password of Airflow's metadata database (AIRFLOW_DB_PASSWORD in .env)."
  type        = string
  sensitive   = true
  ephemeral   = true
}

variable "airflow_jwt_secret" {
  description = "Key that signs Airflow's API tokens (AIRFLOW_JWT_SECRET in .env)."
  type        = string
  sensitive   = true
  ephemeral   = true
}

variable "airflow_fernet_key" {
  description = "Key that encrypts connections in Airflow's database (AIRFLOW_FERNET_KEY in .env). Empty: generated."
  type        = string
  default     = ""
  nullable    = false
  sensitive   = true
  ephemeral   = true
}

variable "airflow_admin_password" {
  description = "Password of the Airflow admin user (AIRFLOW_ADMIN_PASSWORD in .env)."
  type        = string
  sensitive   = true
  ephemeral   = true
}

variable "airflow_admin_user" {
  description = "Name of the Airflow admin user (AIRFLOW_ADMIN_USER in .env)."
  type        = string
  default     = "airflow"
}

variable "secrets_revision" {
  description = "Secret values are written when a secret is created and again only when this number changes: increase it after changing a secret in .env."
  type        = number
  default     = 1

  validation {
    condition     = var.secrets_revision >= 1
    error_message = "secrets_revision starts at 1: the provider writes no value at 0."
  }
}

variable "airflow_image_tag" {
  description = "Tag of lakehouse-platform/airflow-k8s: a hash of the code baked into it, computed by k8s/up.sh."
  type        = string

  validation {
    condition     = can(regex("^[0-9a-f]{12}$", var.airflow_image_tag))
    error_message = "Expected the 12-character code hash that k8s/up.sh computes."
  }
}

variable "airflow_chart" {
  description = "Path of the apache-airflow/airflow chart archive, downloaded and checked by k8s/up.sh."
  type        = string

  validation {
    condition     = fileexists(var.airflow_chart)
    error_message = "Chart archive not found: run k8s/up.sh, which downloads it."
  }
}

variable "trino_chart" {
  description = "Path of the trino/trino chart archive, downloaded and checked by k8s/up.sh."
  type        = string

  validation {
    condition     = fileexists(var.trino_chart)
    error_message = "Chart archive not found: run k8s/up.sh, which downloads it."
  }
}
