# Author: Animesh Kumar Dubey

# Two ECR repositories per project, one for the API image and one for the web UI image (<slug>-ui),
# and with enable_sign_in one each for the sign-in gateway and Keycloak: immutable tags, scan on push, KMS encryption and a lifecycle policy.

locals {
  ecr_images = merge(
    { for slug in keys(local.projects) : slug => slug },
    { for slug in keys(local.projects) : "${slug}-ui" => slug },
    { for image in local.sign_in_images : image => image },
  )
}

resource "aws_ecr_repository" "project" {
  for_each = local.ecr_images

  name                 = "${var.name_prefix}/${each.key}"
  image_tag_mutability = "IMMUTABLE"
  force_delete         = !var.deletion_protection

  image_scanning_configuration {
    scan_on_push = true
  }

  encryption_configuration {
    encryption_type = "KMS"
    kms_key         = local.kms_key_arn
  }

  tags = { Name = each.key }
}

resource "aws_ecr_lifecycle_policy" "project" {
  for_each = local.ecr_images

  repository = aws_ecr_repository.project[each.key].name
  policy = jsonencode({
    rules = [
      {
        rulePriority = 1
        description  = "Expire untagged images after 7 days"
        selection = {
          tagStatus   = "untagged"
          countType   = "sinceImagePushed"
          countUnit   = "days"
          countNumber = 7
        }
        action = { type = "expire" }
      },
      {
        rulePriority = 2
        description  = "Keep the newest ${var.ecr_keep_images} images"
        selection = {
          tagStatus   = "any"
          countType   = "imageCountMoreThan"
          countNumber = var.ecr_keep_images
        }
        action = { type = "expire" }
      },
    ]
  })
}
