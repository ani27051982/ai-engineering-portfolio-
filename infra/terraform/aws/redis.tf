# Author: Animesh Kumar Dubey

# ElastiCache (Redis OSS or Valkey) replication group with TLS in transit, encryption at rest and an
# AUTH token. Cluster mode is off so each project keeps its own database index (0-15).

resource "random_password" "redis_auth" {
  # ElastiCache AUTH tokens: 16-128 printable characters, no @ " or /.
  length           = 48
  special          = true
  override_special = "-_"
}

resource "aws_elasticache_subnet_group" "redis" {
  name       = "${local.name}-redis"
  subnet_ids = aws_subnet.database[*].id
}

resource "aws_elasticache_replication_group" "redis" {
  replication_group_id = "${local.name}-redis"
  description          = "${local.name} shared Redis for rate limits, caches and fast lookups"

  engine               = var.redis_engine
  engine_version       = var.redis_engine_version
  node_type            = var.redis_node_type
  port                 = 6379
  parameter_group_name = var.redis_engine == "valkey" ? "default.valkey${split(".", var.redis_engine_version)[0]}" : "default.redis${split(".", var.redis_engine_version)[0]}"

  num_cache_clusters         = var.high_availability ? 2 : 1
  automatic_failover_enabled = var.high_availability
  multi_az_enabled           = var.high_availability

  subnet_group_name  = aws_elasticache_subnet_group.redis.name
  security_group_ids = [aws_security_group.data["redis"].id]

  transit_encryption_enabled = true
  at_rest_encryption_enabled = true
  kms_key_id                 = local.kms_key_arn
  auth_token                 = random_password.redis_auth.result

  snapshot_retention_limit   = var.high_availability ? 7 : 0
  maintenance_window         = "sun:05:30-sun:06:30"
  auto_minor_version_upgrade = true
  apply_immediately          = !var.deletion_protection

  tags = { Name = "${local.name}-redis" }
}
