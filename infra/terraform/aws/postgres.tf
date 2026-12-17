# Author: Animesh Kumar Dubey

# RDS for PostgreSQL 16 in the isolated database subnets. pgvector is bundled with RDS; each project's
# database, login role and `CREATE EXTENSION vector` are created by the db-bootstrap Job in
# infra/k8s/db-bootstrap, because RDS creates only one database and this module uses provider
# resources only (no postgresql provider).

resource "random_password" "postgres_admin" {
  length           = 32
  special          = true
  override_special = "-_"
}

resource "random_password" "postgres_project" {
  for_each = local.projects

  length           = 32
  special          = true
  override_special = "-_"
}

resource "aws_db_subnet_group" "postgres" {
  name       = "${local.name}-postgres"
  subnet_ids = aws_subnet.database[*].id
  tags       = { Name = "${local.name}-postgres" }
}

resource "aws_db_parameter_group" "postgres" {
  name_prefix = "${local.name}-pg16-"
  family      = "postgres16"
  description = "${local.name} PostgreSQL 16: TLS required, slow query logging"

  parameter {
    name  = "rds.force_ssl"
    value = "1"
  }

  parameter {
    name  = "log_min_duration_statement"
    value = "500"
  }

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_db_instance" "postgres" {
  identifier     = "${local.name}-postgres"
  engine         = "postgres"
  engine_version = var.postgres_engine_version
  instance_class = var.postgres_instance_class

  db_name  = "platform"
  username = "platform_admin"
  password = random_password.postgres_admin.result
  port     = 5432

  allocated_storage     = var.postgres_allocated_storage_gb
  max_allocated_storage = var.postgres_max_allocated_storage_gb
  storage_type          = "gp3"
  storage_encrypted     = true
  kms_key_id            = local.kms_key_arn

  multi_az               = var.high_availability
  db_subnet_group_name   = aws_db_subnet_group.postgres.name
  vpc_security_group_ids = [aws_security_group.data["postgres"].id]
  publicly_accessible    = false
  parameter_group_name   = aws_db_parameter_group.postgres.name

  iam_database_authentication_enabled = true
  auto_minor_version_upgrade          = true
  allow_major_version_upgrade         = false
  backup_retention_period             = var.postgres_backup_retention_days
  backup_window                       = "03:00-04:00"
  maintenance_window                  = "sun:04:30-sun:05:30"
  copy_tags_to_snapshot               = true
  enabled_cloudwatch_logs_exports     = ["postgresql"]
  performance_insights_enabled        = var.high_availability
  performance_insights_kms_key_id     = var.high_availability ? local.kms_key_arn : null

  deletion_protection       = var.deletion_protection
  skip_final_snapshot       = !var.deletion_protection
  final_snapshot_identifier = var.deletion_protection ? "${local.name}-postgres-final" : null
  apply_immediately         = !var.deletion_protection

  tags = { Name = "${local.name}-postgres" }
}
