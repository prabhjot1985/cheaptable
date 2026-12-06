terraform {
  # OpenTofu >= 1.10 or Terraform >= 1.10.
  required_version = ">= 1.10.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.100"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
    tls = {
      source  = "hashicorp/tls"
      version = "~> 4.0"
    }
  }

  # Local state by default. The state holds the cell's Valkvork CA key and
  # tokens (secrets.tf): for anything shared, keep it in an encrypted bucket:
  #   cp backend.tf.example backend.tf   # then edit, and `make init`
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project   = "cheaptable"
      Cell      = var.cell_id
      ManagedBy = "terraform"
    }
  }
}
