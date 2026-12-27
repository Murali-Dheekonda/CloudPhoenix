# CloudPhoenix

Self-healing cloud data infrastructure for reliable event processing,
failure recovery and data integrity monitoring.

## Overview

CloudPhoenix demonstrates how an event-driven data pipeline can detect
invalid records, recover from temporary failures, prevent duplicate
writes and verify the integrity of delivered data.

The project includes a working Python pipeline, simulated AWS services,
a FastAPI backend, a React monitoring dashboard, Docker containerisation
and Terraform infrastructure definitions.

## Architecture

```mermaid
flowchart TD
    A[Source transactions] --> B[AWS S3]
    B --> C[SQS message publication]
    C --> D[Lambda-compatible worker]
    D --> E[Data validation]
    E -->|Valid| F[DynamoDB]
    E -->|Invalid| G[S3 Quarantine]
    D -->|Repeated failures| H[Dead-letter queue]
    H -->|Replay after recovery| C
    F --> I[Pipeline audit and metrics]
    G --> I
    I --> J[FastAPI]
    J --> K[React dashboard]
```

AWS services are simulated locally using Moto. Terraform defines the
proposed deployment infrastructure; live AWS deployment is not required.

## Core Features

- SHA-256 object integrity verification
- Schema and business rule validation
- Duplicate batch and event prevention
- Exponential backoff and retry limits
- Partial batch failure handling
- Dead-letter queue isolation and replay
- Conditional writes using DynamoDB
- Data reconciliation and integrity auditing
- Interactive monitoring dashboard

## Technology Stack

| Layer | Technology |
|---|---|
| Data processing | Python 3.15 |
| AWS SDK | Boto3 |
| Cloud simulation | Moto |
| Storage | S3, SQLite, DynamoDB |
| Messaging | SQS and DLQ |
| Processing | Lambda-compatible handler |
| Backend | FastAPI |
| Frontend | React and Vite |
| Infrastructure | Terraform |
| Containerisation | Docker and Docker Compose |
| Automation | GitHub Actions |
| Testing | Python unittest |

## Quick Start

### Docker

```bash
docker compose up --build
```

Open http://127.0.0.1:8080 and select Run recovery demo.

### Windows local development

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt

cd dashboard
npm ci
npm run build
cd ..

.\Start_CloudPhoenix.cmd
```

The launcher selects an available local port and opens the dashboard.

## Interactive Pipeline Simulator (v1.1)

The dashboard retains the original fixed recovery demo and adds a configurable
run using the **same** simulated S3, SQS, Lambda-compatible worker and DynamoDB
processing path. Use 100 records for a quick demonstration, or increase the
volume up to 10,000. Duplicate, invalid and temporary failure percentages are
configurable from 0 to 30. Inputs are synthetic, with percentage counts rounded
down to whole records; failure percentages apply only to valid unique records.

- Duplicate inputs and invalid amounts are quarantined using the existing validator.
- Delayed valid records are grouped into up to two missing-source batches: a
  retry batch, and (when at least two records are delayed) a DLQ recovery batch.
- A small original batch of up to 25 valid records is replayed to demonstrate
  conditional-write idempotency; the replay is not counted as new input.
- The dashboard reports actual measured throughput, recovered transaction and
  queue-message counts, integrity checks, paginated delivered events and quarantined
  records. Download the full JSON report directly from the dashboard.
- Each run uses isolated in-memory Moto resources and stores the latest report
  locally. The most recent completed report is displayed on refresh or restart.

Run the custom pipeline via the API:

```powershell
$body = @{ records = 100; duplicate_percent = 5; invalid_percent = 10; failure_percent = 5 } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8000/api/pipeline/run" -ContentType "application/json" -Body $body
```

Use the port printed by the launcher if it differs from 8000. Larger runs are
synchronous and can take longer on slower machines; throughput is a local
simulated end-to-end measurement, not real AWS performance. No live AWS calls
are made. The original 8-record demonstration remains unchanged.

## Demonstration Results

| Metric | Verified result |
|---|---:|
| Incoming records | 8 |
| Delivered transactions | 5 |
| Quarantined records | 3 |
| Duplicate writes prevented | 3 |
| Failed processing attempts | 4 |
| Recovered messages | 2 |
| DLQ transfers | 1 |

The demonstration intentionally introduces missing source objects,
invalid records and replayed messages to verify recovery behaviour.

## Performance Benchmark

Measured on a Windows laptop using the local Python and SQLite pipeline.

| Records | Delivered | Rejected | Time (s) | Records/sec |
|---:|---:|---:|---:|---:|
| 1,000 | 850 | 150 | 5.0007 | 199.97 |
| 5,000 | 4,250 | 750 | 22.24 | 224.82 |
| 10,000 | 8,500 | 1,500 | 48.3122 | 206.99 |

All three benchmark workloads completed with HEALTHY audit status.

Reproduce the benchmark:

```bash
python -m scripts.benchmark --records 1000 5000 10000
```

Machine-readable results are stored in `docs/benchmark_results.json`.

These figures are local, single-run benchmarks and do not represent
production AWS throughput.

## Automated Testing

```bash
python -m unittest discover -s tests -v
```

The automated suite includes 15 original tests and six configurable-pipeline tests, covering validation,
retry behaviour, S3 integrity, SQS redrive, DynamoDB conditional writes
and end-to-end recovery.

## Infrastructure Validation

```bash
python scripts/build_lambda.py
terraform -chdir=infrastructure init -backend=false
terraform -chdir=infrastructure validate
```

The infrastructure includes:

- Private encrypted S3 storage
- SQS processing and dead-letter queues
- DynamoDB event storage
- Lambda processing function
- Scoped IAM execution permissions
- CloudWatch logging and DLQ alarm configuration

Do not run terraform apply without reviewing AWS permissions and costs.

## CI Workflow

The GitHub Actions workflow is configured to validate Python tests,
build the Lambda package, validate Terraform, build React and execute
an end-to-end Docker smoke test.

## Repository Structure

```text
CloudPhoenix/
├── src/
├── tests/
├── dashboard/
├── infrastructure/
├── scripts/
├── docs/
├── data/source/
├── .github/workflows/
├── Dockerfile
├── compose.yaml
├── requirements.txt
└── Start_CloudPhoenix.cmd
```

## Limitations

- The AWS integration currently runs in a simulated environment.
- The source dataset is synthetic.
- Local delivery uses SQLite with sequential processing.
- The benchmark does not model concurrent production traffic.
- CloudWatch alarms and the Lambda deployment are defined in Terraform
  but have not been deployed to AWS.
- The dashboard API is intended for local demonstrations, not
  public authenticated production use.

## Author

Murali Venkata Sai Krishna Dheekonda
