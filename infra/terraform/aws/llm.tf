# Author: Animesh Kumar Dubey

# Amazon Bedrock as the LLM endpoint (optional). IAM permissions are in identity.tf; this file keeps
# model traffic on the AWS network with an interface endpoint for bedrock-runtime, reachable only from
# the cluster. Enable model access for the chosen models in the Bedrock console of this account first.

resource "aws_security_group" "bedrock_endpoint" {
  count = var.enable_bedrock ? 1 : 0

  name        = "${local.name}-bedrock-endpoint"
  description = "HTTPS to the bedrock-runtime interface endpoint from the EKS cluster"
  vpc_id      = aws_vpc.main.id

  tags = { Name = "${local.name}-bedrock-endpoint" }
}

resource "aws_vpc_security_group_ingress_rule" "bedrock_from_cluster" {
  count = var.enable_bedrock ? 1 : 0

  security_group_id            = aws_security_group.bedrock_endpoint[0].id
  referenced_security_group_id = aws_eks_cluster.main.vpc_config[0].cluster_security_group_id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
  description                  = "From EKS cluster security group"
}

resource "aws_vpc_endpoint" "bedrock_runtime" {
  count = var.enable_bedrock ? 1 : 0

  vpc_id              = aws_vpc.main.id
  service_name        = "com.amazonaws.${var.region}.bedrock-runtime"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = aws_subnet.private[*].id
  security_group_ids  = [aws_security_group.bedrock_endpoint[0].id]
  private_dns_enabled = true

  tags = { Name = "${local.name}-bedrock-runtime" }
}
