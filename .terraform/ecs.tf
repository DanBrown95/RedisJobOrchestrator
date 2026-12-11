# ecr
resource "aws_ecr_repository" "repo" {
  name                 = var.app_name
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecs_task_definition" "task_definition_dev" {
  family              = "${var.app_name}-dev"
  execution_role_arn  = aws_iam_role.new_role.arn
  network_mode        = "bridge"
  container_definitions = jsonencode([
    {
      name      = "${var.app_name}"
      image     = "${aws_ecr_repository.repo.repository_url}"
      cpu       = 128
      memory    = 128
      essential = true
      portMappings = [
        {
          containerPort = 8000
        }
      ]
    }
  ])
  lifecycle {
    ignore_changes = [container_definitions, cpu, memory]
  }
  tags = {
    environment = "dev"
  }
}

resource "aws_ecs_task_definition" "task_definition_qa" {
  family              = "${var.app_name}-qa"
  execution_role_arn  = aws_iam_role.new_role.arn
  network_mode        = "bridge"
  container_definitions = jsonencode([
    {
      name      = "${var.app_name}"
      image     = "${aws_ecr_repository.repo.repository_url}"
      cpu       = 128
      memory    = 128
      essential = true
      portMappings = [
        {
          containerPort = 8000
        }
      ]
    }
  ])
  lifecycle {
    ignore_changes = [container_definitions, cpu, memory]
  }
  tags = {
    environment = "qa"
  }
}

resource "aws_ecs_task_definition" "task_definition_prod" {
  family              = "${var.app_name}-prod"
  execution_role_arn  = aws_iam_role.new_role.arn
  network_mode        = "bridge"
  container_definitions = jsonencode([
    {
      name      = "${var.app_name}"
      image     = "${aws_ecr_repository.repo.repository_url}"
      cpu       = 128
      memory    = 128
      essential = true
      portMappings = [
        {
          containerPort = 8000
        }
      ]
    }
  ])
  lifecycle {
    ignore_changes = [container_definitions, cpu, memory]
  }
  tags = {
    environment = "prod"
  }
}

resource "aws_ecs_service" "dev" {
  name                               = "${var.app_name}-dev"
  cluster                            = local.cluster_arn_dev
  desired_count                      = 0
  deployment_maximum_percent         = 100
  deployment_minimum_healthy_percent = 0
  task_definition                    = aws_ecs_task_definition.task_definition_dev.arn

  lifecycle {
    ignore_changes = [desired_count, task_definition, deployment_maximum_percent, deployment_minimum_healthy_percent]
  }

}

resource "aws_ecs_service" "qa" {
  name                               = "${var.app_name}-qa"
  cluster                            = local.cluster_arn_dev
  desired_count                      = 0
  deployment_maximum_percent         = 100
  deployment_minimum_healthy_percent = 0
  task_definition                    = aws_ecs_task_definition.task_definition_qa.arn

  lifecycle {
    ignore_changes = [desired_count, task_definition, deployment_maximum_percent, deployment_minimum_healthy_percent]
  }
}

resource "aws_ecs_service" "prod" {
  name                               = "${var.app_name}-prod"
  cluster                            = local.cluster_arn_prod
  desired_count                      = 0

  deployment_maximum_percent         = 200
  deployment_minimum_healthy_percent = 100
  task_definition                    = aws_ecs_task_definition.task_definition_prod.arn

  lifecycle {
    ignore_changes = [desired_count, task_definition, deployment_maximum_percent, deployment_minimum_healthy_percent]
  }
}

resource "aws_cloudwatch_log_group" "cw_log_group_dev" {
  name = "/ecs/${var.app_name}/dev"

  retention_in_days = 3
}

resource "aws_cloudwatch_log_group" "cw_log_group_qa" {
  name = "/ecs/${var.app_name}/qa"

  retention_in_days = 7
}

resource "aws_cloudwatch_log_group" "cw_log_group_prod" {
  name = "/ecs/${var.app_name}/prod"

  retention_in_days = 30
}
