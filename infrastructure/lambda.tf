# CLOUDWATCH LOG GROUP

resource "aws_cloudwatch_log_group" "worker" {
  name              = "/aws/lambda/cloudphoenix-worker"
  retention_in_days = 14
}


# IAM EXECUTION ROLE

resource "aws_iam_role" "worker" {
  name = "cloudphoenix-lambda-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"

    Statement = [{
      Effect = "Allow"

      Principal = {
        Service = "lambda.amazonaws.com"
      }

      Action = "sts:AssumeRole"
    }]
  })
}


# LEAST-PRIVILEGE IAM POLICY

resource "aws_iam_role_policy" "worker" {
  name = "cloudphoenix-worker-policy"
  role = aws_iam_role.worker.id

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [

      {
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = "${aws_s3_bucket.data.arn}/raw/*"
      },

      {
        Effect   = "Allow"
        Action   = ["s3:PutObject"]
        Resource = "${aws_s3_bucket.data.arn}/quarantine/*"
      },

      {
        Effect = "Allow"

        Action = [
          "sqs:ReceiveMessage",
          "sqs:DeleteMessage",
          "sqs:GetQueueAttributes"
        ]

        Resource = aws_sqs_queue.processing.arn
      },

      {
        Effect = "Allow"

        Action = [
          "dynamodb:PutItem",
          "dynamodb:GetItem"
        ]

        Resource = aws_dynamodb_table.events.arn
      },

      {
        Effect = "Allow"

        Action = [
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]

        Resource = "${aws_cloudwatch_log_group.worker.arn}:log-stream:*"
      }

    ]
  })
}


# AWS LAMBDA FUNCTION

resource "aws_lambda_function" "worker" {

  function_name = "cloudphoenix-worker"

  role = aws_iam_role.worker.arn

  handler = "src.lambda_worker.lambda_handler"

  runtime = "python3.15"

  architectures = ["x86_64"]

  filename = "${path.module}/../dist/cloudphoenix-worker.zip"

  source_code_hash = filebase64sha256(
    "${path.module}/../dist/cloudphoenix-worker.zip"
  )

  timeout     = 30
  memory_size = 256

  depends_on = [
    aws_iam_role_policy.worker,
    aws_cloudwatch_log_group.worker
  ]
}


# SQS LAMBDA TRIGGER

resource "aws_lambda_event_source_mapping" "processing" {

  event_source_arn = aws_sqs_queue.processing.arn

  function_name = aws_lambda_function.worker.arn

  batch_size = 10

  enabled = true

  function_response_types = [
    "ReportBatchItemFailures"
  ]

  depends_on = [
    aws_iam_role_policy.worker
  ]
}


# DEAD-LETTER QUEUE MONITORING

resource "aws_cloudwatch_metric_alarm" "dlq_messages" {

  alarm_name = "cloudphoenix-dlq-messages"

  alarm_description = "Failed messages detected in CloudPhoenix DLQ"

  namespace = "AWS/SQS"

  metric_name = "ApproximateNumberOfMessagesVisible"

  statistic = "Maximum"

  period = 60

  evaluation_periods = 1

  threshold = 1

  comparison_operator = "GreaterThanOrEqualToThreshold"

  treat_missing_data = "notBreaching"

  dimensions = {
    QueueName = aws_sqs_queue.dead_letter.name
  }
}


output "lambda_function_name" {
  value = aws_lambda_function.worker.function_name
}
