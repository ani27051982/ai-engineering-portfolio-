# Author: Animesh Kumar Dubey

# IAM role for the AWS Load Balancer Controller, which turns the projects' Ingresses (class "alb") into load
# balancers. Pods cannot borrow the node role (IMDS hop limit 1), so the controller needs a role of its own.
# The controller itself is installed with Helm, see infra/README.md.
#
# policies/aws-load-balancer-controller.json is the policy the controller project publishes for v3.6.3
# (docs/install/iam_policy.json, Apache License 2.0), unchanged; replace it together with the chart version.

data "aws_iam_policy_document" "load_balancer_controller_trust" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.eks.arn]
    }

    condition {
      test     = "StringEquals"
      variable = "${local.oidc_issuer}:sub"
      values   = ["system:serviceaccount:kube-system:aws-load-balancer-controller"]
    }

    condition {
      test     = "StringEquals"
      variable = "${local.oidc_issuer}:aud"
      values   = ["sts.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "load_balancer_controller" {
  name                 = "${local.name}-load-balancer-controller"
  description          = "IRSA role for kube-system/aws-load-balancer-controller"
  assume_role_policy   = data.aws_iam_policy_document.load_balancer_controller_trust.json
  max_session_duration = 3600
}

resource "aws_iam_policy" "load_balancer_controller" {
  name        = "${local.name}-load-balancer-controller"
  description = "Permissions of the AWS Load Balancer Controller"
  policy      = replace(file("${path.module}/policies/aws-load-balancer-controller.json"), "arn:aws:", "arn:${local.partition}:")
}

resource "aws_iam_role_policy_attachment" "load_balancer_controller" {
  role       = aws_iam_role.load_balancer_controller.name
  policy_arn = aws_iam_policy.load_balancer_controller.arn
}
