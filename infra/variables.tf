variable "target_account_id" {
  type        = string
  description = "Explicit account allowlist for any real plan. Mock tests use a fictional ID."
  validation {
    condition     = can(regex("^[0-9]{12}$", var.target_account_id))
    error_message = "Supply a 12-digit account ID."
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "worker" {
  description = "Existing private network, TLS endpoints, ECR repository, and Secrets Manager references. No plaintext credentials."
  type = object({
    private_subnets       = set(string)
    security_group        = string
    repository_arn        = string
    image                 = string
    brokers               = string
    directory_url         = string
    jdbc_url              = string
    database_user         = string
    database_password_arn = string
    kafka_jaas_arn        = string
  })

  validation {
    condition     = length(var.worker.private_subnets) >= 2
    error_message = "Use at least two private subnets."
  }

  validation {
    condition     = can(regex("@sha256:[0-9a-f]{64}$", var.worker.image))
    error_message = "Pin the worker image by digest."
  }

  validation {
    condition     = can(regex("^https://[A-Za-z0-9.-]+(:[0-9]+)?/?$", var.worker.directory_url))
    error_message = "The directory must be an HTTPS origin without credentials."
  }

  validation {
    condition     = can(regex("^jdbc:postgresql://[A-Za-z0-9.-]+(:[0-9]+)?/[A-Za-z0-9_]+[?]sslmode=verify-full$", var.worker.jdbc_url))
    error_message = "Supply a PostgreSQL URL with full hostname and certificate verification."
  }

  validation {
    condition = alltrue([
      for ref in [var.worker.kafka_jaas_arn, var.worker.database_password_arn] :
      can(regex("^arn:aws:secretsmanager:[a-z0-9-]+:[0-9]{12}:secret:.+$", ref))
    ])
    error_message = "Use Secrets Manager ARNs for the database password and Kafka JAAS config."
  }
}
