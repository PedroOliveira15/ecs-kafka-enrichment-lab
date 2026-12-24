mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
}

variables {
  target_account_id = "123456789012"
  worker = {
    private_subnets       = ["subnet-11111111111111111", "subnet-22222222222222222"]
    security_group        = "sg-33333333333333333"
    repository_arn        = "arn:aws:ecr:us-east-1:123456789012:repository/network-worker"
    image                 = "123456789012.dkr.ecr.us-east-1.amazonaws.com/network-worker@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    brokers               = "broker.example.invalid:9096"
    directory_url         = "https://directory.example.invalid"
    jdbc_url              = "jdbc:postgresql://db.example.invalid:5432/telemetry?sslmode=verify-full"
    database_user         = "network_worker"
    database_password_arn = "arn:aws:secretsmanager:us-east-1:123456789012:secret:network/db-a1b2c3"
    kafka_jaas_arn        = "arn:aws:secretsmanager:us-east-1:123456789012:secret:network/kafka-a1b2c3"
  }
}

run "private_idle_worker" {
  command = plan
  assert {
    condition     = !one(aws_ecs_service.worker.network_configuration).assign_public_ip && aws_ecs_service.worker.desired_count == 0
    error_message = "The worker must start at zero replicas in private subnets."
  }
  assert {
    condition     = one(jsondecode(aws_ecs_task_definition.worker.container_definitions)).readonlyRootFilesystem && one(jsondecode(aws_ecs_task_definition.worker.container_definitions)).user == "10001:10001"
    error_message = "The container must run without root on a read-only filesystem."
  }
  assert {
    condition     = length(one(jsondecode(aws_ecs_task_definition.worker.container_definitions)).secrets) == 2 && alltrue([for entry in one(jsondecode(aws_ecs_task_definition.worker.container_definitions)).environment : !contains(["SPRING_DATASOURCE_PASSWORD", "KAFKA_JAAS_CONFIG"], entry.name)])
    error_message = "Provide only secret references, never inline credentials."
  }
}

run "reject_mutable_image" {
  command = plan
  variables {
    worker = merge(var.worker, { image = "example.invalid/worker:latest" })
  }
  expect_failures = [var.worker]
}

run "reject_plaintext_directory" {
  command = plan
  variables {
    worker = merge(var.worker, { directory_url = "http://example.invalid" })
  }
  expect_failures = [var.worker]
}

run "reject_unverified_database" {
  command = plan
  variables {
    worker = merge(var.worker, { jdbc_url = "jdbc:postgresql://db.example.invalid/telemetry?sslmode=disable" })
  }
  expect_failures = [var.worker]
}


run "reject_inline_password" {
  command = plan
  variables {
    worker = merge(var.worker, { database_password_arn = "not-a-secret-reference" })
  }
  expect_failures = [var.worker]
}

run "reject_single_subnet" {
  command = plan
  variables {
    worker = merge(var.worker, { private_subnets = ["subnet-11111111111111111"] })
  }
  expect_failures = [var.worker]
}
