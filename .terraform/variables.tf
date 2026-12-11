variable "app_name" {
  description = "The name of our application. Used to help with consistent naming conventions"
  default     = "redis-job-orchestrator"
}

variable "cluster_name_prod" {
  description = "Name of the ECS cluster the prod service runs in. Must match ECS_CLUSTER for deploy_prod in .circleci/config.yml"
  default     = "RedisJobOrchestrator"
}

variable "cluster_name_dev" {
  description = "Name of the ECS cluster the dev and qa services run in. Must match ECS_CLUSTER for deploy_dev/deploy_qa in .circleci/config.yml"
  default     = "RedisJobOrchestrator"
}

variable "network_mode" {
  description = "The network configuration used by our ecs service"
  default = "bridge"
}
