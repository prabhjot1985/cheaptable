# One role per node group. Each may read only its own SSM paths: an explicit
# Deny overrides AmazonSSMManagedInstanceCore's read-everything, so no agent
# (or container using its role) can read the controller's key or admin token.

locals {
  ssm_read = var.single_node ? {
    controller = ["${local.ssm_prefix}/", "${local.workloads_ssm}/apg/"]
    } : {
    controller = ["${local.ssm_prefix}/"]
    etcd       = local.agent_ssm
    storage    = local.agent_ssm
    edge       = concat(local.agent_ssm, ["${local.workloads_ssm}/apg/"])
  }
  agent_ssm = [
    "${local.ssm_prefix}/ca_cert",
    "${local.ssm_prefix}/join_token",
    "${local.ssm_prefix}/registry_auth",
  ]
}

data "aws_iam_policy_document" "assume_ec2" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "node" {
  for_each = local.groups

  name               = "${local.name}-${each.key}"
  assume_role_policy = data.aws_iam_policy_document.assume_ec2.json
}

resource "aws_iam_role_policy_attachment" "ssm_core" {
  for_each   = local.groups
  role       = aws_iam_role.node[each.key].name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

# The agent logs in to ECR with the node's role.
resource "aws_iam_role_policy_attachment" "ecr_read" {
  for_each   = local.groups
  role       = aws_iam_role.node[each.key].name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly"
}

data "aws_iam_policy_document" "ssm" {
  for_each = local.ssm_read

  statement {
    sid       = "ReadOwnParameters"
    actions   = ["ssm:GetParameter", "ssm:GetParameters", "ssm:GetParametersByPath"]
    resources = [for p in each.value : "arn:aws:ssm:${var.aws_region}:${data.aws_caller_identity.current.account_id}:parameter${p}*"]
  }

  statement {
    sid           = "DenyOtherParameters"
    effect        = "Deny"
    actions       = ["ssm:GetParameter", "ssm:GetParameters", "ssm:GetParametersByPath", "ssm:GetParameterHistory"]
    not_resources = [for p in each.value : "arn:aws:ssm:*:*:parameter${p}*"]
  }
}

resource "aws_iam_role_policy" "ssm" {
  for_each = local.ssm_read
  name     = "ssm"
  role     = aws_iam_role.node[each.key].name
  policy   = data.aws_iam_policy_document.ssm[each.key].json
}

# Partition nodes own the SlateDB prefixes (spec §8.2). The compactor (M5)
# will get its own group and the same grant.
data "aws_iam_policy_document" "data_bucket" {
  statement {
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.data.arn]
  }
  statement {
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = ["${aws_s3_bucket.data.arn}/*"]
  }
}

resource "aws_iam_role_policy" "data_bucket" {
  name   = "data-bucket"
  role   = aws_iam_role.node[var.single_node ? "controller" : "storage"].name
  policy = data.aws_iam_policy_document.data_bucket.json
}

# cheaptable-control reads shard manifests (GetTenantUsage).
data "aws_iam_policy_document" "data_bucket_read" {
  statement {
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.data.arn]
  }
  statement {
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.data.arn}/*"]
  }
}

resource "aws_iam_role_policy" "data_bucket_read" {
  name   = "data-bucket-read"
  role   = aws_iam_role.node["controller"].name
  policy = data.aws_iam_policy_document.data_bucket_read.json
}

resource "aws_iam_instance_profile" "node" {
  for_each = local.groups
  name     = "${local.name}-${each.key}"
  role     = aws_iam_role.node[each.key].name
}
