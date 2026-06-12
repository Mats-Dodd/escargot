terraform {
  required_version = ">= 1.5"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.0"
    }
  }
}

provider "aws" {
  region = var.region
}

variable "region" {
  description = "AWS region for the benchmark bucket."
  type        = string
  default     = "us-east-1"
}

variable "bucket_prefix" {
  description = "Name prefix for the benchmark bucket; a random suffix is appended."
  type        = string
  default     = "escargot-bench"
}

variable "object_expiration_days" {
  description = "Auto-expire benchmark objects after this many days (janitor for run junk)."
  type        = number
  default     = 1
}

resource "random_id" "suffix" {
  byte_length = 4
}

resource "aws_s3_bucket" "bench" {
  bucket        = "${var.bucket_prefix}-${random_id.suffix.hex}"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "bench" {
  bucket = aws_s3_bucket.bench.id

  block_public_acls       = true
  block_public_policy      = true
  ignore_public_acls       = true
  restrict_public_buckets  = true
}

resource "aws_s3_bucket_lifecycle_configuration" "bench" {
  bucket = aws_s3_bucket.bench.id

  rule {
    id     = "expire-bench-objects"
    status = "Enabled"

    filter {}

    expiration {
      days = var.object_expiration_days
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

output "bucket" {
  description = "Name of the benchmark bucket; export as BENCH_BUCKET."
  value       = aws_s3_bucket.bench.id
}

output "region" {
  description = "Region of the benchmark bucket; export as AWS_REGION."
  value       = var.region
}
