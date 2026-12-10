# ── SlateDB data bucket ──────────────────────────────────────────────────────
# Every table's SSTables and manifests: tenants/<tenant_id>/tables/<table_id>/.

resource "aws_s3_bucket" "data" {
  # The region is in the name: S3 keeps a deleted name from other regions for a while.
  bucket        = "${local.name}-data-${data.aws_caller_identity.current.account_id}-${var.aws_region}"
  force_destroy = var.data_bucket_force_destroy
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket                  = aws_s3_bucket.data.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
    bucket_key_enabled = true
  }
}

# Not versioned: SlateDB's objects are immutable and its own GC deletes them;
# versioning would keep every compacted-away SSTable. Backups are M6
# (SlateDB checkpoints), not bucket versions.

resource "aws_s3_bucket_lifecycle_configuration" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    id     = "abort-incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 2
    }
  }
}

# ── Container images ─────────────────────────────────────────────────────────
# `make images` builds the workspace Dockerfile once per binary and pushes here.

locals {
  images = ["cheaptable-node", "cheaptable-control", "cheaptable-compactor"]
}

resource "aws_ecr_repository" "image" {
  for_each = toset(local.images)

  name                 = "${local.name}/${each.key}"
  image_tag_mutability = "IMMUTABLE" # tags are vX.Y.Z or dev-<sha>, never reused
  force_delete         = var.ecr_force_delete

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecr_lifecycle_policy" "image" {
  for_each   = aws_ecr_repository.image
  repository = each.value.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep the last 50 dev builds"
      selection = {
        tagStatus     = "tagged"
        tagPrefixList = ["dev-"]
        countType     = "imageCountMoreThan"
        countNumber   = 50
      }
      action = { type = "expire" }
    }]
  })
}
