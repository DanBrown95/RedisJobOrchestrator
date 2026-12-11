resource "aws_iam_user" "user" {
  name = "redis-job-orchestrator-devops"
}

data "aws_iam_policy_document" "deploy_policy" {
  statement {
    effect = "Allow"
    actions = [
        "ecr:GetLifecyclePolicyPreview",
        "ecr:GetDownloadUrlForLayer",
        "ecr:ListTagsForResource",
        "ecr:BatchDeleteImage",
        "ecr:UploadLayerPart",
        "ecr:ListImages",
        "ecr:DeleteLifecyclePolicy",
        "ecr:PutImage",
        "ecr:BatchGetImage",
        "ecr:CompleteLayerUpload",
        "ecr:DescribeImages",
        "ecr:TagResource",
        "ecr:DescribeRepositories",
        "ecr:InitiateLayerUpload",
        "ecr:BatchCheckLayerAvailability",
        "ecr:GetLifecyclePolicy",
        "ecr:GetRepositoryPolicy",
        "ecr:GetAuthorizationToken",
        "ecs:RegisterTaskDefinition"
    ]
    resources = ["*"]
  }
  statement {
    effect = "Allow"
    actions = [
        "ecs:UpdateService",
    ]
    resources = ["arn:aws:ecs:${local.region}:${local.account_id}:service/*/${var.app_name}-*"]
  }
  statement {
    effect = "Allow"
    actions = [
        "iam:PassRole"
    ]
    resources = [aws_iam_role.new_role.arn]
  }
}

resource "aws_iam_policy" "deploy_policy" {
  name        = "${var.app_name}-deploy-policy"
  path        = "/"
  description = "Custom IAM Policy for deployment user - deployments"

  policy = data.aws_iam_policy_document.deploy_policy.json
}

resource "aws_iam_user_policy_attachment" "deploy_policy_attachments" {
  user       = aws_iam_user.user.name
  policy_arn = aws_iam_policy.deploy_policy.arn
}
