# ECS Task, Service and EC2 Instance trust polices
data "aws_iam_policy_document" "role_document" {
  version = "2012-10-17"
  statement {
    sid     = ""
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type = "Service"
      # required so ec2 instances and ecs service/tasks can assume the role this policy is attached to
      identifiers = ["ecs-tasks.amazonaws.com", "ec2.amazonaws.com", "ecs.amazonaws.com"]
    }
  }
}

# ECS Service and task policy
data "aws_iam_policy_document" "ecs_service_policy" {
  statement {
    sid    = "ECSTaskManagement"
    effect = "Allow"
    actions = [
      "servicediscovery:Get*",
      "servicediscovery:List*",
      "servicediscovery:RegisterInstance",
      "servicediscovery:UpdateInstanceCustomHealthStatus"
    ]
    resources = ["*"]
  }

  statement {
    sid    = "CWLogGroupManagement"
    effect = "Allow"
    actions = ["logs:CreateLogGroup",
      "logs:DescribeLogGroups",
    "logs:PutRetentionPolicy"]
    resources = ["arn:aws:logs:*:*:log-group:/ecs/*"]
  }

  statement {
    sid    = "CWLogStreamManagement"
    effect = "Allow"
    actions = ["logs:CreateLogStream",
      "logs:DescribeLogStreams",
    "logs:PutLogEvents"]
    resources = ["arn:aws:logs:*:*:log-group:/ecs/*:log-stream:*"]
  }

  statement {
    sid       = "ExecuteCommandSessionManagement"
    effect    = "Allow"
    actions   = ["ssm:DescribeSessions"]
    resources = ["*"]
  }

  statement {
    sid     = "ExecuteCommand"
    effect  = "Allow"
    actions = ["ssm:StartSession"]
    resources = ["arn:aws:ecs:*:*:task/*",
    "arn:aws:ssm:*:*:document/AmazonECS-ExecuteInteractiveCommand"]
  }

  statement {
    sid     = "ParameterStoreManagement"
    effect  = "Allow"
    actions = ["kms:Decrypt", "ssm:GetParameter", "ssm:GetParameters", "ssm:GetParametersByPath"]
    resources = [
      for name in local.ssm_parameter_names :
      "arn:aws:ssm:${local.region}:${local.account_id}:parameter/${var.app_name}/*/${name}"
    ]
  }
}

# role for ecs service
resource "aws_iam_role" "new_role" {
  name               = "${var.app_name}-task-role"
  assume_role_policy = data.aws_iam_policy_document.role_document.json
}

# inline policy for managing ECS services and tasks
resource "aws_iam_role_policy" "ecs_service_inline_policy" {
  name   = "ecsServicePolicy"
  role   = aws_iam_role.new_role.name
  policy = data.aws_iam_policy_document.ecs_service_policy.json
}

# AWS managed role needed for ECS task to run; represents the task execution role in the task definition
resource "aws_iam_role_policy_attachment" "role_attachment" {
  role       = aws_iam_role.new_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

# AWS managed role for ECS-optimized AMI's to automatically register containers to clusters
resource "aws_iam_role_policy_attachment" "role_attachment_EC2" {
  role       = aws_iam_role.new_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonEC2ContainerServiceforEC2Role"
}
