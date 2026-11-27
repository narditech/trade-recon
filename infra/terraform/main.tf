terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { Project = "trade-recon", ManagedBy = "terraform" }
  }
}

data "aws_availability_zones" "available" {}

# ---------- Network ----------
resource "aws_vpc" "main" {
  cidr_block           = "10.40.0.0/16"
  enable_dns_hostnames = true
}

resource "aws_subnet" "private" {
  count             = 2
  vpc_id            = aws_vpc.main.id
  cidr_block        = cidrsubnet(aws_vpc.main.cidr_block, 8, count.index)
  availability_zone = data.aws_availability_zones.available.names[count.index]
}

resource "aws_security_group" "app" {
  name   = "trade-recon-app"
  vpc_id = aws_vpc.main.id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "db" {
  name   = "trade-recon-db"
  vpc_id = aws_vpc.main.id

  ingress {
    from_port       = 5432
    to_port         = 5432
    protocol        = "tcp"
    security_groups = [aws_security_group.app.id]
  }
}

# ---------- Kafka (MSK Serverless, IAM auth) ----------
resource "aws_msk_serverless_cluster" "trades" {
  cluster_name = "trade-recon"

  vpc_config {
    subnet_ids         = aws_subnet.private[*].id
    security_group_ids = [aws_security_group.app.id]
  }

  client_authentication {
    sasl {
      iam { enabled = true }
    }
  }
}

# ---------- Postgres ----------
resource "aws_db_subnet_group" "db" {
  name       = "trade-recon"
  subnet_ids = aws_subnet.private[*].id
}

resource "aws_db_instance" "recon" {
  identifier                  = "trade-recon"
  engine                      = "postgres"
  engine_version              = "16"
  instance_class              = var.db_instance_class
  allocated_storage           = 20
  db_name                     = "recon"
  username                    = "recon"
  manage_master_user_password = true # password lives in Secrets Manager, never in state
  db_subnet_group_name        = aws_db_subnet_group.db.name
  vpc_security_group_ids      = [aws_security_group.db.id]
  storage_encrypted           = true
  backup_retention_period     = 7
  deletion_protection         = var.environment == "prod"
  skip_final_snapshot         = var.environment != "prod"
}

# ---------- Compute (ECS Fargate) ----------
resource "aws_ecr_repository" "app" {
  name                 = "trade-recon"
  image_tag_mutability = "IMMUTABLE"
  image_scanning_configuration { scan_on_push = true }
}

resource "aws_ecs_cluster" "main" {
  name = "trade-recon"
  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

resource "aws_cloudwatch_log_group" "app" {
  name              = "/ecs/trade-recon"
  retention_in_days = 30
}

data "aws_iam_policy_document" "ecs_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "task_execution" {
  name               = "trade-recon-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy_attachment" "task_execution" {
  role       = aws_iam_role.task_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role" "task" {
  name               = "trade-recon-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

# Least privilege: the consumer may only read the trade topics and write the DLQ.
data "aws_iam_policy_document" "kafka" {
  statement {
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
    resources = [aws_msk_serverless_cluster.trades.arn]
  }
  statement {
    actions   = ["kafka-cluster:ReadData", "kafka-cluster:DescribeTopic"]
    resources = ["${replace(aws_msk_serverless_cluster.trades.arn, ":cluster/", ":topic/")}/trades.*"]
  }
  statement {
    actions   = ["kafka-cluster:WriteData"]
    resources = ["${replace(aws_msk_serverless_cluster.trades.arn, ":cluster/", ":topic/")}/trades.dlq"]
  }
  statement {
    actions   = ["kafka-cluster:AlterGroup", "kafka-cluster:DescribeGroup"]
    resources = ["${replace(aws_msk_serverless_cluster.trades.arn, ":cluster/", ":group/")}/trade-recon"]
  }
}

resource "aws_iam_role_policy" "kafka" {
  role   = aws_iam_role.task.id
  policy = data.aws_iam_policy_document.kafka.json
}

locals {
  services = {
    api      = { command = ["uvicorn", "recon.api:app", "--host", "0.0.0.0", "--port", "8000"] }
    consumer = { command = ["python", "-m", "recon.consumer"] }
  }
}

resource "aws_ecs_task_definition" "svc" {
  for_each                 = local.services
  family                   = "trade-recon-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 256
  memory                   = 512
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.task.arn

  container_definitions = jsonencode([{
    name      = each.key
    image     = "${aws_ecr_repository.app.repository_url}:${var.image_tag}"
    command   = each.value.command
    essential = true
    environment = [
      { name = "KAFKA_BOOTSTRAP", value = aws_msk_serverless_cluster.trades.bootstrap_brokers_sasl_iam },
      { name = "DB_HOST", value = aws_db_instance.recon.address },
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.app.name
        awslogs-region        = var.region
        awslogs-stream-prefix = each.key
      }
    }
  }])
}

resource "aws_ecs_service" "svc" {
  for_each        = local.services
  name            = "trade-recon-${each.key}"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.svc[each.key].arn
  desired_count   = 1
  launch_type     = "FARGATE"

  network_configuration {
    subnets         = aws_subnet.private[*].id
    security_groups = [aws_security_group.app.id]
  }

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }
}
