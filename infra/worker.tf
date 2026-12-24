data "aws_caller_identity" "current" {}

locals {
  worker_name = "network-enrichment"
  ecs_trust = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Condition = {
        StringEquals = { "aws:SourceAccount" = data.aws_caller_identity.current.account_id }
      }
    }]
  })
}

resource "aws_ecs_cluster" "worker" {
  name = local.worker_name
}

resource "aws_cloudwatch_log_group" "worker" {
  name              = "/ecs/${local.worker_name}"
  retention_in_days = 14
}

# The application uses Kafka, JDBC and HTTPS. It needs no AWS API permissions.
resource "aws_iam_role" "application" {
  name               = "${local.worker_name}-app"
  assume_role_policy = local.ecs_trust
}

resource "aws_iam_role" "execution" {
  name               = "${local.worker_name}-execution"
  assume_role_policy = local.ecs_trust
}

resource "aws_iam_role_policy" "execution" {
  role = aws_iam_role.execution.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["ecr:GetAuthorizationToken"]
        Resource = "*"
      },
      {
        Effect   = "Allow"
        Action   = ["ecr:BatchCheckLayerAvailability", "ecr:GetDownloadUrlForLayer", "ecr:BatchGetImage"]
        Resource = var.worker.repository_arn
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "${aws_cloudwatch_log_group.worker.arn}:*"
      },
      {
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue"]
        Resource = [var.worker.database_password_arn, var.worker.kafka_jaas_arn]
      }
    ]
  })
}

resource "aws_ecs_task_definition" "worker" {
  family                   = local.worker_name
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "1024"
  task_role_arn            = aws_iam_role.application.arn
  execution_role_arn       = aws_iam_role.execution.arn

  container_definitions = jsonencode([{
    name                   = "worker"
    image                  = var.worker.image
    essential              = true
    user                   = "10001:10001"
    readonlyRootFilesystem = true
    environment = [
      { name = "SPRING_DATASOURCE_URL", value = var.worker.jdbc_url },
      { name = "SPRING_DATASOURCE_USERNAME", value = var.worker.database_user },
      { name = "SPRING_KAFKA_BOOTSTRAP_SERVERS", value = var.worker.brokers },
      { name = "DIRECTORY_URL", value = var.worker.directory_url }
    ]
    secrets = [
      { name = "SPRING_DATASOURCE_PASSWORD", valueFrom = var.worker.database_password_arn },
      { name = "KAFKA_JAAS_CONFIG", valueFrom = var.worker.kafka_jaas_arn }
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.worker.name
        awslogs-region        = var.region
        awslogs-stream-prefix = local.worker_name
      }
    }
  }])
}

resource "aws_ecs_service" "worker" {
  name                   = local.worker_name
  cluster                = aws_ecs_cluster.worker.arn
  task_definition        = aws_ecs_task_definition.worker.arn
  launch_type            = "FARGATE"
  desired_count          = 0
  enable_execute_command = false
  network_configuration {
    subnets          = var.worker.private_subnets
    security_groups  = [var.worker.security_group]
    assign_public_ip = false
  }
  depends_on = [aws_iam_role_policy.execution]
}
