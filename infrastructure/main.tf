terraform {
  required_version = ">= 1.6.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

variable "aws_region" {
  type    = string
  default = "eu-west-2"
}

variable "bucket_name" {
  description = "Globally unique S3 bucket name"
  type        = string
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "CloudPhoenix"
      Environment = "Development"
      ManagedBy   = "Terraform"
    }
  }
}

# S3 STORAGE

resource "aws_s3_bucket" "data" {
  bucket = var.bucket_name
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket = aws_s3_bucket.data.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  bucket = aws_s3_bucket.data.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# DEAD-LETTER QUEUE

resource "aws_sqs_queue" "dead_letter" {
  name                      = "cloudphoenix-dead-letter"
  message_retention_seconds = 1209600
  sqs_managed_sse_enabled   = true
}

# PROCESSING QUEUE

resource "aws_sqs_queue" "processing" {
  name                       = "cloudphoenix-processing"
  visibility_timeout_seconds = 180
  message_retention_seconds  = 345600
  receive_wait_time_seconds  = 20
  sqs_managed_sse_enabled    = true

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dead_letter.arn
    maxReceiveCount     = 5
  })
}

resource "aws_sqs_queue_redrive_allow_policy" "dead_letter" {
  queue_url = aws_sqs_queue.dead_letter.id

  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns = [
      aws_sqs_queue.processing.arn
    ]
  })
}

# DYNAMODB

resource "aws_dynamodb_table" "events" {
  name         = "cloudphoenix-events"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "event_id"

  attribute {
    name = "event_id"
    type = "S"
  }
}

# OUTPUTS

output "data_bucket_name" {
  value = aws_s3_bucket.data.bucket
}

output "processing_queue_url" {
  value = aws_sqs_queue.processing.url
}

output "dead_letter_queue_url" {
  value = aws_sqs_queue.dead_letter.url
}

output "event_table_name" {
  value = aws_dynamodb_table.events.name
}
